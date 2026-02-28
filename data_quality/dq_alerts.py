# data-quality/dq_alerts.py

from kafka import KafkaProducer
import json

producer = KafkaProducer(
    bootstrap_servers="kafka:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

ALERT_TOPIC = "retail.dq.alerts"

def send_dq_alert(record, reason):

    payload = {
        "failed_record": record,
        "reason": reason
    }

    producer.send(ALERT_TOPIC, payload)
    producer.flush()