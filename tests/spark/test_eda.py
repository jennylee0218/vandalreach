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


def test_spikes_need_a_full_trailing_week_and_real_prior_traffic(spark):
    import datetime as dt
    d = lambda k: dt.date(2026, 8, 1) + dt.timedelta(days=k)
    rows = [
        ("First_day", d(0), 50000, 0.0, 50000.0),           # day 1 of the data: no history yet -> excluded
        ("Day_seven", d(6), 50000, 10.0, 4545.5),            # still inside the first week -> excluded
        ("Brand_new", d(20), 40000, 0.0, 40000.0),           # no prior traffic: a new page, not a spike
        ("Small_day", d(20), 9000, 100.0, 89.1),             # under 10,000 views -> excluded
        ("Real_spike", d(10), 30000, 200.0, 149.3),          # kept
        ("Bigger_spike", d(30), 60000, 150.0, 397.4),        # kept, ranked first
    ]
    pday = spark.createDataFrame(rows, "title string, date date, views long, prev7_avg double, spike_ratio double")
    got = [r.title for r in eda_job.spikes(pday).collect()]
    assert got == ["Bigger_spike", "Real_spike"]
