from event_generator.order_event_generator import OrderEventGenerator
from event_generator.event_publisher import EventPublisher
from event_generator.rate_controller import RateController
from event_generator.chaos_mode import ChaosMode
import yaml

# read Kafka configuration to keep bootstrap servers/topics in one place
with open("configs/kafka_config.yaml", "r") as f:
    kafka_conf = yaml.safe_load(f)

bootstrap = kafka_conf.get("bootstrap_servers", "localhost:9092")
topic_orders = kafka_conf.get("topics", {}).get("orders", "retail.orders")

publisher = EventPublisher(bootstrap)
rate = RateController(events_per_second=200)

while True:
    event = OrderEventGenerator.generate()
    events = ChaosMode.apply(event)

    for e in events:
        publisher.publish(topic_orders, e)

    rate.throttle()