import pytest

pyspark = pytest.importorskip("pyspark")
from streaming_jobs.common.watermark_utils import apply_watermark
from pyspark.sql import SparkSession

def test_watermark_application():

    spark = SparkSession.builder.master("local[1]").getOrCreate()

    df = spark.createDataFrame([], "event_timestamp TIMESTAMP")

    result = apply_watermark(df, "event_timestamp", "10 minutes")

    assert result is not None