from faker import Faker
from event_generator.base_event import BaseEvent

fake = Faker()

class CustomerEventGenerator:

    @staticmethod
    def generate():
        base = BaseEvent.generate_event_metadata()

        return {
            **base,
            "customer_id": f"CUST-{fake.random_int(1000,9999)}",
            "first_name": fake.first_name(),
            "last_name": fake.last_name(),
            "email": fake.email()
        }