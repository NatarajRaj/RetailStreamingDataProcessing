import uuid
from datetime import datetime

class BaseEvent:

    @staticmethod
    def generate_event_metadata():
        return {
            "event_id": str(uuid.uuid4()),
            "event_time": datetime.utcnow().isoformat(),
            "source": "retail-platform"
        }