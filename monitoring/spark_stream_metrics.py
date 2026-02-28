# monitoring/spark_stream_metrics.py

from pyspark.sql import SparkSession
import time

spark = SparkSession.builder.getOrCreate()

def print_stream_metrics(query):

    progress = query.lastProgress

    if progress:
        print("Input Rows:", progress["numInputRows"])
        print("Processed Rows Per Second:", progress["processedRowsPerSecond"])
        print("Batch Duration:", progress["batchDuration"])

while True:
    for q in spark.streams.active:
        print_stream_metrics(q)
    time.sleep(30)