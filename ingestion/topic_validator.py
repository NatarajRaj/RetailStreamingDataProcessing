REQUIRED_FIELDS = ["event_id", "event_time"]

def validate_event(event):
    for field in REQUIRED_FIELDS:
        if field not in event:
            return False
    return True