from pyspark.sql.functions import *

daily_df = (
    orders_df
    .withColumn("event_date", to_date("event_timestamp"))
    .groupBy("event_date", "store_id")
    .agg(
        sum("amount").alias("daily_revenue")
    )
)

query = (
    daily_df.writeStream
    .format("delta")
    .outputMode("complete")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .start(GOLD_PATH)
)