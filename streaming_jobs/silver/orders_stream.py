from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from delta.tables import DeltaTable
import yaml

# -------------------------
# Load Config
# -------------------------
with open("configs/app_config.yaml", "r") as f:
    app_config = yaml.safe_load(f)

BRONZE_PATH = app_config["paths"]["bronze_path"] + "/orders"
SILVER_PATH = app_config["paths"]["silver_path"] + "/orders"
CHECKPOINT_PATH = app_config["paths"]["checkpoint_path"] + "/silver_orders"
WATERMARK_DELAY = app_config["streaming"]["watermark_delay"]

# -------------------------
# Spark Session
# -------------------------
spark = (
    SparkSession.builder
    .appName("SilverOrdersStream")
    .config("spark.sql.shuffle.partitions", "200")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# -------------------------
# Read Bronze
# -------------------------
bronze_df = (
    spark.readStream
    .format("delta")
    .load(BRONZE_PATH)
)

# -------------------------
# Deduplicate
# -------------------------
clean_df = (
    bronze_df
    .withWatermark("event_timestamp", WATERMARK_DELAY)
    .dropDuplicates(["order_id"])
)

# -------------------------
# MERGE Logic
# -------------------------
def upsert_to_silver(batch_df, batch_id):

    if DeltaTable.isDeltaTable(spark, SILVER_PATH):
        delta_table = DeltaTable.forPath(spark, SILVER_PATH)

        delta_table.alias("target") \
            .merge(
                batch_df.alias("source"),
                "target.order_id = source.order_id"
            ) \
            .whenMatchedUpdateAll() \
            .whenNotMatchedInsertAll() \
            .execute()

    else:
        batch_df.write.format("delta").mode("overwrite").save(SILVER_PATH)

# -------------------------
# Write Stream
# -------------------------
query = (
    clean_df.writeStream
    .foreachBatch(upsert_to_silver)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .start()
)

query.awaitTermination()