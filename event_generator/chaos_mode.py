import random
from datetime import datetime, timedelta

class ChaosMode:

    @staticmethod
    def apply(event):

        # 20% chance duplicate
        if random.random() < 0.2:
            return [event, event]

        # 20% chance late event
        if random.random() < 0.2:
            event["event_time"] = (
                datetime.utcnow() - timedelta(minutes=15)
            ).isoformat()

        # 10% chance out-of-order
        if random.random() < 0.1:
            event["event_time"] = (
                datetime.utcnow() - timedelta(minutes=5)
            ).isoformat()

        return [event]