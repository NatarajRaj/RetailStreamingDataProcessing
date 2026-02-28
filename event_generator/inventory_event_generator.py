import random
from event_generator.base_event import BaseEvent

class InventoryEventGenerator:

    @staticmethod
    def generate():
        base = BaseEvent.generate_event_metadata()

        return {
            **base,
            "product_id": f"PROD-{random.randint(1000,9999)}",
            "store_id": f"STORE-{random.randint(1,20)}",
            "quantity": random.randint(-5, 20)
        }