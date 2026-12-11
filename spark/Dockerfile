# Local Spark for VandalReach: Spark 3.5.3 on Java 11 (the Mac's Java 25 can't run PySpark 3.5).
# Same Spark line as Dataproc 2.2, so a job that runs here only meets cluster-shaped problems there.
#   docker build -t wikiwatch-spark:1 spark/
FROM spark:3.5.3-python3
USER root
RUN pip3 install --no-cache-dir "numpy==1.24.4" "pytest==8.3.4" "pymongo==4.10.1" \
 && rm -rf /root/.cache
ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip
ENV SPARK_HOME=/opt/spark
USER 185
