# scripts/replay_stream_events.py

from kafka import KafkaProducer
import json
import sys

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "retail.orders"

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

def replay_from_file(file_path):

    with open(file_path, "r") as f:
        for line in f:
            event = json.loads(line.strip())
            producer.send(TOPIC, event)

    producer.flush()
    print("Replay completed.")


if __name__ == "__main__":
    file_path = sys.argv[1]
    replay_from_file(file_path)