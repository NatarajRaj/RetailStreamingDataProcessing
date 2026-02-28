inventory_df = spark.readStream.format("delta").load(SILVER_PATH)

alerts = (
    inventory_df
    .filter(col("quantity") < 5)
    .select(
        col("product_id"),
        col("store_id"),
        col("quantity"),
        current_timestamp().alias("alert_time")
    )
)

query = (
    alerts.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .start(GOLD_PATH)
)