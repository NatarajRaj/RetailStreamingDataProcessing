from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from delta.tables import DeltaTable
import yaml

# -------------------------
# Load Config
# -------------------------
with open("configs/app_config.yaml", "r") as f:
    app_config = yaml.safe_load(f)

BRONZE_PATH = app_config["paths"]["bronze_path"] + "/products"
SILVER_PATH = app_config["paths"]["silver_path"] + "/products"
CHECKPOINT_PATH = app_config["paths"]["checkpoint_path"] + "/silver_products"
WATERMARK_DELAY = app_config["streaming"]["watermark_delay"]

# -------------------------
# Spark Session
# -------------------------
spark = (
    SparkSession.builder
    .appName("SilverProductsStream")
    .config("spark.sql.shuffle.partitions", "200")
    .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# -------------------------
# Read Bronze Stream
# -------------------------
bronze_df = (
    spark.readStream
    .format("delta")
    .load(BRONZE_PATH)
)

# -------------------------
# Deduplication
# -------------------------
clean_df = (
    bronze_df
    .withWatermark("event_timestamp", WATERMARK_DELAY)
    .dropDuplicates(["product_id"])
)

# -------------------------
# Upsert Function
# -------------------------
def upsert_to_silver(batch_df, batch_id):

    if batch_df.count() == 0:
        return

    if DeltaTable.isDeltaTable(spark, SILVER_PATH):
        delta_table = DeltaTable.forPath(spark, SILVER_PATH)

        (
            delta_table.alias("target")
            .merge(
                batch_df.alias("source"),
                "target.product_id = source.product_id"
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    else:
        (
            batch_df
            .write
            .format("delta")
            .mode("overwrite")
            .partitionBy("event_date")
            .save(SILVER_PATH)
        )

# -------------------------
# Write Stream
# -------------------------
query = (
    clean_df.writeStream
    .foreachBatch(upsert_to_silver)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .outputMode("update")
    .start()
)

query.awaitTermination()