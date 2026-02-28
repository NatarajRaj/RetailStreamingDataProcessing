from delta.tables import DeltaTable


def upsert_delta(spark, batch_df, target_path, merge_condition):

    if batch_df.rdd.isEmpty():
        return

    if DeltaTable.isDeltaTable(spark, target_path):
        delta_table = DeltaTable.forPath(spark, target_path)

        (
            delta_table.alias("target")
            .merge(
                batch_df.alias("source"),
                merge_condition
            )
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
        )

    else:
        batch_df.write.format("delta").mode("overwrite").save(target_path)