"""Group chat and private messages."""
import json
import threading
import time

import protocol as P

CHAT_STREAM = 1


class Chat:
    def __init__(self, my_id, transport, membership, on_display=print):
        self.my_id = my_id
        self.transport = transport
        self.membership = membership
        self.on_display = on_display
        self.history = []
        self._lock = threading.Lock()
        self._msg_id = int(time.time() * 1000)

    def _next_id(self):
        with self._lock:
            self._msg_id += 1
            return self._msg_id

    @staticmethod
    def _clip(text):
        return (
