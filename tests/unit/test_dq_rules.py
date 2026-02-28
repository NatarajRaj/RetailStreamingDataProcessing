from data_quality.streaming_dq_rules import DQ_RULES

def test_orders_required_columns():
    assert "order_id" in DQ_RULES["orders"]["required_columns"]