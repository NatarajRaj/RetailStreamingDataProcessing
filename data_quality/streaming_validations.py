# data-quality/streaming_validations.py

from pyspark.sql.functions import *
from streaming_dq_rules import DQ_RULES


def validate_required_columns(df, stream_name):

    required_cols = DQ_RULES[stream_name]["required_columns"]

    for col_name in required_cols:
        df = df.withColumn(
            f"{col_name}_is_null",
            col(col_name).isNull()
        )

    return df


def validate_numeric_range(df, stream_name):

    rules = DQ_RULES[stream_name]

    if stream_name == "orders":
        df = df.withColumn(
            "amount_invalid",
            (col("amount") < rules["amount_min"]) |
            (col("amount") > rules["amount_max"])
        )

    if stream_name == "inventory":
        df = df.withColumn(
            "quantity_invalid",
            (col("quantity") < rules["quantity_min"]) |
            (col("quantity") > rules["quantity_max"])
        )

    return df


def split_valid_invalid(df):

    validation_columns = [c for c in df.columns if c.endswith("_invalid") or c.endswith("_is_null")]

    invalid_condition = None

    for col_name in validation_columns:
        condition = col(col_name) == True
        invalid_condition = condition if invalid_condition is None else (invalid_condition | condition)

    valid_df = df.filter(~invalid_condition)
    invalid_df = df.filter(invalid_condition)

    return valid_df, invalid_df
