"""Spark tests need pyspark, which only the Docker image has: spark/run_local.sh python3 -m pytest -q tests"""
import importlib.util

collect_ignore = [] if importlib.util.find_spec("pyspark") else ["spark"]
