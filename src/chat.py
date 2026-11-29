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
            text.encode("utf-8")[:700]
            .decode("utf-8", "ignore")
        )

    @staticmethod
    def _encode(data):

        return json.dumps(data).encode("utf-8")

    @staticmethod
    def _decode(payload):

        data = json.loads(payload.decode("utf-8"))

        if not isinstance(data, dict):
            raise ValueError("Invalid chat payload")

        return data

    def _send_to(self, peer_id, msg_type, payload):

        try:
            addr = self.membership.addr_of(peer_id)

        except KeyError:
            return False

        self.transport.send(
            addr,
            msg_type,
            payload,
            stream=CHAT_STREAM
        )

        return True

    def send_group(self, text):

        text = self._clip(text)

        payload = self._encode({

            "msg_id": self._next_id(),
            "text": text,
            "ts": time.time()

        })

        for peer_id in self.membership.live_ids():

            if peer_id != self.my_id:

                self._send_to(
                    peer_id,
                    P.CHAT,
                    payload
                )

        with self._lock:
            self.history.append(f"[me] {text}")

    def send_private(self, to_id, text):

        text = self._clip(text)

        payload = self._encode({

            "to": to_id,
            "msg_id": self._next_id(),
            "text": text,
            "ts": time.time()

        })

        ok = self._send_to(
            to_id,
            P.CHAT_PRIVATE,
            payload
        )

        if ok:

            line = (
                f"[me -> {self.membership.name_of(to_id)}] "
                f"{text}"
            )

            with self._lock:
                self.history.append(line)

        return ok

    def handle(self, msg, addr):

        try:

            info = self._decode(msg.payload)

        except (ValueError, UnicodeDecodeError, json.JSONDecodeError):
            return

        name = self.membership.name_of(msg.sender_id)

        if msg.msg_type == P.CHAT:

            line = f"[{name}] {info.get('text', '')}"

        elif msg.msg_type == P.CHAT_PRIVATE:

            if info.get("to") != self.my_id:
                return

            line = (
                f"[private from {name}] "
                f"{info.get('text', '')}"
            )

        else:
            return

        with self._lock:
            self.history.append(line)

        self.on_display(line)
