from pyspark.sql.functions import *
from delta.tables import DeltaTable
from pyspark.sql import SparkSession
import yaml

with open("configs/app_config.yaml", "r") as f:
    app_config = yaml.safe_load(f)

BRONZE_PATH = app_config["paths"]["bronze_path"] + "/customers"
SILVER_PATH = app_config["paths"]["silver_path"] + "/customers_scd2"
CHECKPOINT_PATH = app_config["paths"]["checkpoint_path"] + "/customers_scd2"

spark = SparkSession.builder.appName("CustomerSCD2Stream").getOrCreate()

bronze_df = spark.readStream.format("delta").load(BRONZE_PATH)

def scd2_merge(batch_df, batch_id):

    batch_df = batch_df \
        .withColumn("effective_start_date", current_timestamp()) \
        .withColumn("effective_end_date", lit(None).cast("timestamp")) \
        .withColumn("is_current", lit(True))

    if DeltaTable.isDeltaTable(spark, SILVER_PATH):
        delta_table = DeltaTable.forPath(spark, SILVER_PATH)

        delta_table.alias("target").merge(
            batch_df.alias("source"),
            "target.customer_id = source.customer_id AND target.is_current = true"
        ).whenMatchedUpdate(
            set={
                "effective_end_date": current_timestamp(),
                "is_current": "false"
            }
        ).whenNotMatchedInsertAll().execute()

    else:
        batch_df.write.format("delta").mode("overwrite").save(SILVER_PATH)

query = (
    bronze_df.writeStream
    .foreachBatch(scd2_merge)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .start()
)

query.awaitTermination()