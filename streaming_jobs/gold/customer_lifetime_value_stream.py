clv_df = (
    orders_df
    .groupBy("customer_id")
    .agg(
        sum("amount").alias("lifetime_value"),
        count("order_id").alias("total_orders")
    )
)

query = (
    clv_df.writeStream
    .format("delta")
    .outputMode("complete")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .start(GOLD_PATH)
)