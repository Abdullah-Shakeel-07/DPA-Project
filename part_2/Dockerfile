# Part 2 image: the same Spark image as Part 1, plus Kafka
FROM jupyter/pyspark-notebook:spark-3.5.0
ENV PYTHONPATH=/usr/local/spark/python:/usr/local/spark/python/lib/py4j-0.10.9.7-src.zip

# Part 2: Python library to talk to Kafka
RUN pip install --no-cache-dir confluent-kafka==2.6.0

# Part 2: download the Spark-Kafka connector now (at build time),
# so the streaming notebook works even without internet later
RUN python -c "from pyspark.sql import SparkSession; \
SparkSession.builder.master('local[1]').config('spark.jars.packages', 'org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0').getOrCreate().stop()"
