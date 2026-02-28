import random
from faker import Faker
from event_generator.base_event import BaseEvent

fake = Faker()

class OrderEventGenerator:

    @staticmethod
    def generate():
        base = BaseEvent.generate_event_metadata()

        return {
            **base,
            "order_id": f"ORD-{random.randint(100000,999999)}",
            "customer_id": f"CUST-{random.randint(1000,9999)}",
            "store_id": f"STORE-{random.randint(1,20)}",
            "amount": round(random.uniform(100, 5000), 2),
            "currency": "INR",
            "event_type": random.choice(["CREATE", "UPDATE"])
        }