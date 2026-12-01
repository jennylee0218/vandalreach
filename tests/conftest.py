"""Two environments run these tests:
  .venv (laptop):      .venv/bin/python -m pytest -q tests             -> everything except tests/spark
  Docker Spark image:  spark/run_local.sh python3 -m pytest -q tests   -> everything except the DuckDB/pandas tests
`make test` runs both, so every test runs somewhere."""
import importlib.util

has = lambda m: importlib.util.find_spec(m) is not None  # noqa: E731

collect_ignore = [] if has("pyspark") else ["spark"]
if not (has("pandas") and has("duckdb")):
    collect_ignore.append("test_evaluate.py")
