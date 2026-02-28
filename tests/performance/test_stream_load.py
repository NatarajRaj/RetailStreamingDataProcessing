import time
from event_generator.order_event_generator import OrderEventGenerator

def test_generate_100k_events():

    start = time.time()

    for _ in range(100000):
        OrderEventGenerator.generate()

    duration = time.time() - start

    print("Generated 100k events in:", duration)

    assert duration < 5  # performance threshold