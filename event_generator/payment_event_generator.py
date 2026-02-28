import random
from event_generator.base_event import BaseEvent

class PaymentEventGenerator:

    @staticmethod
    def generate():
        base = BaseEvent.generate_event_metadata()

        return {
            **base,
            "payment_id": f"PAY-{random.randint(100000,999999)}",
            "order_id": f"ORD-{random.randint(100000,999999)}",
            "method": random.choice(["CARD", "UPI", "NETBANKING"]),
            "status": random.choice(["SUCCESS", "FAILED"])
        }