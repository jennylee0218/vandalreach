"""Train the revert-risk model on gold/edits with Spark ML, and score every edit for the ranking study.

  label     reverted (identity revert) within 48 hours
  split     by time: edits before --test-from train, edits from --test-from on test (no peeking ahead);
            with --test-from omitted (one-day sample) a seeded 80/20 random split is used instead
  models    logistic regression (readable weights) and gradient-boosted trees; the better test AUC wins
  outputs   <lake>/models/risk            the chosen PipelineModel (the stream job loads it)
            <lake>/gold/edits_scored      test-period edits with p_revert, for the "review only 5%" study
            <lake>/models/risk_report/      AUCs, weights, class balance (one JSON line)

  spark/run_local.sh spark-submit /work/spark/train_model.py --lake /work/data/lake
"""
from __future__ import annotations

import argparse
import json

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from wikiwatch.features import FEATURES, add_features


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--lake", required=True)
    ap.add_argument("--test-from", help="first day of the test period, e.g. 2026-10-01")
    a = ap.parse_args()
    spark = (SparkSession.builder.appName("wikiwatch-train")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    lake = a.lake.rstrip("/")

    edits = spark.read.parquet(f"{lake}/gold/edits")
    data = add_features(edits).withColumn("label", F.col("label_reverted_48h").cast("double"))
    if a.test_from:
        train, test = data.where(F.col("date") < a.test_from), data.where(F.col("date") >= a.test_from)
    else:
        train, test = data.randomSplit([0.8, 0.2], seed=32030)
    train, test = train.cache(), test.cache()

    assemble = VectorAssembler(inputCols=FEATURES, outputCol="raw_features")
    scale = StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True)
    candidates = {
        "logistic_regression": Pipeline(stages=[assemble, scale, LogisticRegression(maxIter=50, regParam=0.001)]),
        "gradient_boosted_trees": Pipeline(stages=[assemble, scale, GBTClassifier(maxIter=40, maxDepth=5, seed=32030)]),
    }
    auc = BinaryClassificationEvaluator(metricName="areaUnderROC")
    pr = BinaryClassificationEvaluator(metricName="areaUnderPR")
    report, fitted = {"features": FEATURES, "split": a.test_from or "random 80/20 (seed 32030)"}, {}
    for name, pipe in candidates.items():
        model = pipe.fit(train)
        pred = model.transform(test)
        report[name] = {"test_auc_roc": round(auc.evaluate(pred), 4), "test_auc_pr": round(pr.evaluate(pred), 4)}
        fitted[name] = model
    lr = fitted["logistic_regression"].stages[-1]
    report["logistic_regression"]["weights_per_sd"] = dict(zip(FEATURES, [round(w, 3) for w in lr.coefficients]))
    best = max(candidates, key=lambda n: report[n]["test_auc_roc"])
    report["chosen"] = best
    counts = test.groupBy("label").count().collect()
    report["test_rows"] = {str(int(r["label"])): r["count"] for r in counts}
    report["train_rows"] = train.count()

    fitted[best].write().overwrite().save(f"{lake}/models/risk")
    p1 = F.udf(lambda v: float(v[1]), "double")      # P(reverted); avoids pyspark.ml.functions (needs pandas)
    scored = fitted[best].transform(test).withColumn("p_revert", p1("probability"))
    scored.select("rev_id", "ts", "date", "title", "editor_type", "views_lag3h", "views_prev7d_avg",
                  "label_reverted_48h", "secs_to_revert", "incident_id", "exposure_views", "p_revert") \
        .write.mode("overwrite").parquet(f"{lake}/gold/edits_scored")
    # one small JSON text file; works the same on local disk and on GCS
    spark.createDataFrame([(json.dumps(report),)], ["value"]).coalesce(1).write.mode("overwrite") \
        .text(f"{lake}/models/risk_report")
    print("[wikiwatch] model report " + json.dumps(report), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
