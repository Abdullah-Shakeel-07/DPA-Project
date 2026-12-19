FROM quay.io/jupyter/pyspark-notebook:spark-3.5.3

RUN pip install --no-cache-dir pyspark==3.5.3

RUN python -c "from pyspark.sql import SparkSession; \
SparkSession.builder.master('local[1]').config('spark.jars.packages', 'graphframes:graphframes:0.8.4-spark3.5-s_2.12').getOrCreate().stop()"