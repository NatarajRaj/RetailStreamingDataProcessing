def apply_watermark(df, column_name, delay):

    return df.withWatermark(column_name, delay)