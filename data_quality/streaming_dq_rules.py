# data-quality/streaming_dq_rules.py

DQ_RULES = {
    "orders": {
        "required_columns": [
            "order_id",
            "customer_id",
            "store_id",
            "amount",
            "event_timestamp"
        ],
        "amount_min": 0,
        "amount_max": 100000
    },

    "inventory": {
        "required_columns": [
            "product_id",
            "store_id",
            "quantity"
        ],
        "quantity_min": -100,
        "quantity_max": 100000
    }
}