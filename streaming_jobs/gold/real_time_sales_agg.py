from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import yaml

# -------------------------
# Load Config
# -------------------------
with open("configs/app_config.yaml", "r") as f:
    app_config = yaml.safe_load(f)

SILVER_PATH = app_config["paths"]["silver_path"] + "/orders"
GOLD_PATH = app_config["paths"]["gold_path"] + "/real_time_sales"
CHECKPOINT_PATH = app_config["paths"]["checkpoint_path"] + "/gold_sales"

WATERMARK_DELAY = app_config["streaming"]["watermark_delay"]

# -------------------------
# Spark Session
# -------------------------
spark = (
    SparkSession.builder
    .appName("RealTimeSalesAggregation")
    .getOrCreate()
)

# -------------------------
# Read Silver Orders
# -------------------------
orders_df = (
    spark.readStream
    .format("delta")
    .load(SILVER_PATH)
)

# -------------------------
# Window Aggregation
# -------------------------
agg_df = (
    orders_df
    .withWatermark("event_timestamp", WATERMARK_DELAY)
    .groupBy(
        window(col("event_timestamp"), "5 minutes"),
        col("store_id")
    )
    .agg(
        sum("amount").alias("total_sales"),
        count("order_id").alias("order_count")
    )
)

# -------------------------
# Write to Gold
# -------------------------
query = (
    agg_df.writeStream
    .format("delta")
    .outputMode("update")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .start(GOLD_PATH)
)

query.awaitTermination()