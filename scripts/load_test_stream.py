# scripts/load_test_stream.py

from event_generator.order_event_generator import OrderEventGenerator
from event_generator.event_publisher import EventPublisher
import time

EVENTS_PER_SECOND = 5000
DURATION_SECONDS = 60

publisher = EventPublisher("localhost:9092")

def load_test():

    start_time = time.time()

    while time.time() - start_time < DURATION_SECONDS:

        for _ in range(EVENTS_PER_SECOND):
            event = OrderEventGenerator.generate()
            publisher.publish("retail.orders", event)

        time.sleep(1)

    print("Load test completed.")

if __name__ == "__main__":
    load_test()