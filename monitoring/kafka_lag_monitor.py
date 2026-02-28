# monitoring/kafka_lag_monitor.py

from kafka import KafkaConsumer

BOOTSTRAP_SERVERS = "localhost:9092"
GROUP_ID = "retail-ingestion-group"
TOPIC = "retail.orders"

def get_lag():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        enable_auto_commit=False
    )

    partitions = consumer.partitions_for_topic(TOPIC)
    total_lag = 0

    for p in partitions:
        tp = consumer.assignment()
        end_offsets = consumer.end_offsets([tp])

        for topic_partition, end_offset in end_offsets.items():
            committed = consumer.committed(topic_partition)
            lag = end_offset - committed
            total_lag += lag

    print("Total Kafka Lag:", total_lag)
    return total_lag


if __name__ == "__main__":
    get_lag()