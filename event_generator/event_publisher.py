from kafka import KafkaProducer
import json

class EventPublisher:

    def __init__(self, bootstrap_servers):
        # kafka-python producer with JSON serialization
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            acks="all",
            retries=5
        )

    def publish(self, topic, event):
        # non-blocking send
        self.producer.send(topic, event)

    def flush(self):
        self.producer.flush()