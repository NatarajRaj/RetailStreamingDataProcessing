"""CDC listener skeleton (placeholder for Debezium/Kafka Connect integration)."""

def start_cdc_listener():
    # Hook to start CDC ingestion
    print("CDC listener started (placeholder)")
from kafka import KafkaConsumer
import json
from topic_validator import validate_event
from dead_letter_handler import send_to_dlq

class CDCListener:

    def __init__(self, bootstrap_servers, topic):
        self.consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            group_id="retail-ingestion-group",
            auto_offset_reset="earliest",
            enable_auto_commit=False
        )
        self.topic = topic

    def start(self):
        print(f"Listening to topic: {self.topic}")

        for msg in self.consumer:
            try:
                event = json.loads(msg.value.decode("utf-8"))

                if validate_event(event):
                    print("Valid event received:", event)
                else:
                    send_to_dlq(event, reason="Validation failed")

                self.consumer.commit()

            except Exception as e:
                send_to_dlq(msg.value, reason=str(e))