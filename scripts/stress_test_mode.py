# scripts/stress_test_mode.py

from event_generator.order_event_generator import OrderEventGenerator
from event_generator.chaos_mode import ChaosMode
from event_generator.event_publisher import EventPublisher
import time
import random

publisher = EventPublisher("localhost:9092")

def stress_test():

    while True:

        event = OrderEventGenerator.generate()

        # 50% chance chaos
        if random.random() < 0.5:
            events = ChaosMode.apply(event)
        else:
            events = [event]

        for e in events:
            publisher.publish("retail.orders", e)

        # Random burst spike
        if random.random() < 0.2:
            for _ in range(1000):
                publisher.publish("retail.orders", OrderEventGenerator.generate())

        time.sleep(0.01)


if __name__ == "__main__":
    stress_test()