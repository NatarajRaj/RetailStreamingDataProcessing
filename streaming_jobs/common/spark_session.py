from pyspark.sql.functions import *


def add_ingestion_metadata(df):

    return (
        df
        .withColumn("ingestion_timestamp", current_timestamp())
        .withColumn("event_date", to_date(col("event_timestamp")))
    )


def deduplicate_stream(df, key_columns, watermark_delay):

    return (
        df
        .withWatermark("event_timestamp", watermark_delay)
        .dropDuplicates(key_columns)
    )