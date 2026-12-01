"""log2 bins used by every EDA histogram."""
from pyspark.sql import functions as F

import importlib.util, sys
from pathlib import Path

spec = importlib.util.spec_from_file_location("eda_job", Path(__file__).resolve().parents[2] / "spark" / "eda_job.py")
eda_job = importlib.util.module_from_spec(spec); spec.loader.exec_module(eda_job)


def test_log2_bins_put_fractions_below_one_in_bin_zero(spark):
    df = spark.createDataFrame([(v,) for v in (0.0, 0.3, 0.99, 1.0, 1.9, 2.0, 3.0, 4.0, 1023.0, 1024.0)], "v double")
    got = [r.b for r in df.select(eda_job.log2_bin(F.col("v")).alias("b")).collect()]
    assert got == [0, 0, 0, 1, 1, 2, 2, 3, 10, 11]     # bin k holds [2^(k-1), 2^k)
