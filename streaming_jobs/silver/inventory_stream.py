from pyspark.sql.functions import *

inventory_df = (
    spark.readStream
    .format("delta")
    .load(BRONZE_PATH)
)

low_inventory = (
    inventory_df
    .filter(col("quantity") < 0)
)

query = (
    low_inventory.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .start(SILVER_PATH)
)

query.awaitTermination()