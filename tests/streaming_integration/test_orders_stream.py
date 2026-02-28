import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession
from streaming_jobs.common.merge_utils import upsert_delta

def test_orders_upsert(tmp_path):

    spark = SparkSession.builder.master("local[2]").getOrCreate()

    data = [
        ("ORD1", "C1", 100.0),
        ("ORD1", "C1", 200.0)  # update
    ]

    df = spark.createDataFrame(data, ["order_id", "customer_id", "amount"])

    target_path = str(tmp_path / "silver_orders")

    upsert_delta(
        spark,
        df,
        target_path,
        "target.order_id = source.order_id"
    )

    result = spark.read.format("delta").load(target_path)

    assert result.count() == 1