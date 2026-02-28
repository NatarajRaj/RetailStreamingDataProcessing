from kafka import KafkaProducer
import json

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

DLQ_TOPIC = "retail.dlq"

def send_to_dlq(event, reason):
    payload = {
        "failed_event": event,
        "error_reason": reason
    }

    producer.send(DLQ_TOPIC, payload)
    producer.flush()
    print("Sent to DLQ:", payload)