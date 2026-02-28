import pytest
import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession
from streaming_jobs.common.merge_utils import upsert_delta

def test_upsert_empty_batch(tmp_path):

    spark = SparkSession.builder.master("local[1]").appName("test").getOrCreate()

    df = spark.createDataFrame([], "id STRING, value INT")

    target_path = str(tmp_path / "delta_table")

    # Should not fail
    upsert_delta(spark, df, target_path, "target.id = source.id")

    assert True