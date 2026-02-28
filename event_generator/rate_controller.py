import time

class RateController:

    def __init__(self, events_per_second):
        self.delay = 1.0 / events_per_second

    def throttle(self):
        time.sleep(self.delay)