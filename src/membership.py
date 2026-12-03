"""Peer discovery and membership: JOIN, JOIN_ACK, HEARTBEAT, LEAVE."""

import json
import random
import threading
import time
import traceback

import protocol as P


DEFAULT_PORT_RANGE = range(5000, 5011)

HEARTBEAT_INTERVAL = 1.0
DEAD_AFTER = 4.0


class Membership:

    def __init__(
        self,
        my_id,
        port,
        name,
        transport,
        on_peer_joined,
        on_peer_dead,
        port_range=DEFAULT_PORT_RANGE,
        heartbeat_interval=HEARTBEAT_INTERVAL,
        dead_after=DEAD_AFTER
    ):

        self.my_id = my_id
        self.port = port
        self.name = name
        self.transport = transport

        self.on_peer_joined = on_peer_joined
        self.on_peer_dead = on_peer_dead

        self.port_range = port_range
        self.hb_interval = heartbeat_interval
        self.dead_after = dead_after

        self._lock = threading.RLock()

        self._members = {}

        self._joined = threading.Event()
        self._stop_event = threading.Event()

        self._running = False
        self.session = random.getrandbits(32)   # changes every time this peer restarts
        self._threads = []

    # --------------------------------------------------
    # PUBLIC API
    # --------------------------------------------------

    def join(self, bootstrap=None, timeout=5.0):

        self._start_threads()

        payload = self._join_payload()

        end = time.monotonic() + timeout

        while time.monotonic() < end and not self._joined.is_set():

            self._send_join(payload, bootstrap)

            remaining = end - time.monotonic()

            self._joined.wait(min(1.0, max(0.0, remaining)))

        return self._joined.is_set()

    def handle(self, msg, addr):

        try:

            if msg.msg_type == P.JOIN:
                self._on_join(msg, addr)

            elif msg.msg_type == P.JOIN_ACK:
                self._on_join_ack(msg, addr)

            elif msg.msg_type == P.HEARTBEAT:
                self._on_heartbeat(msg, addr)

            elif msg.msg_type == P.LEAVE:
                self._remove(msg.sender_id)

        except (ValueError, TypeError, KeyError, json.JSONDecodeError):

            traceback.print_exc()

    def leave(self):

        for addr in self._targets():

            self.transport.send(
                addr,
                P.LEAVE,
                b"{}",
                reliable=False
            )

        time.sleep(0.3)

        self.stop()

    def stop(self):

        self._running = False
        self._stop_event.set()

        current = threading.current_thread()

        for thread in self._threads:

            if thread is not current:
                thread.join(timeout=1.0)

    def live_ids(self):

        with self._lock:

            return sorted(
                [self.my_id] + list(self._members)
            )

    def addr_of(self, peer_id):

        with self._lock:

            member = self._members[peer_id]

            return (
                member["ip"],
                member["port"]
            )

    def name_of(self, peer_id):

        if peer_id == self.my_id:
            return self.name

        with self._lock:

            member = self._members.get(peer_id)

            return (
                member["name"]
                if member
                else f"peer{peer_id}"
            )

    def peer_unreachable(self, addr):

        with self._lock:

            ids = [
                peer_id
                for peer_id, member in self._members.items()
                if (member["ip"], member["port"]) == tuple(addr)
            ]

        for peer_id in ids:
            self._remove(peer_id)

    def summary(self):

        with self._lock:

            return {
                peer_id: (
                    f'{member["name"]}@'
                    f'{member["ip"]}:'
                    f'{member["port"]}'
                )
                for peer_id, member in self._members.items()
            }

    # --------------------------------------------------
    # INTERNAL HELPERS
    # --------------------------------------------------

    def _join_payload(self):

        return self._encode({
            "id": self.my_id,
            "port": self.port,
            "name": self.name,
            "session": self.session
        })

    @staticmethod
    def _encode(data):

        return json.dumps(data).encode("utf-8")

    @staticmethod
    def _decode(payload):

        data = json.loads(payload.decode("utf-8"))

        if not isinstance(data, dict):
            raise ValueError("Invalid membership payload")

        return data

    def _start_threads(self):

        if self._running:
            return

        self._running = True
        self._stop_event.clear()

        self._threads = [

            threading.Thread(
                target=self._heartbeat_loop,
                daemon=True
            ),

            threading.Thread(
                target=self._monitor_loop,
                daemon=True
            )
        ]

        for thread in self._threads:
            thread.start()

    def _send_join(self, payload, bootstrap):

        if bootstrap:

            self.transport.send(
                tuple(bootstrap),
                P.JOIN,
                payload,
                reliable=False
            )

            return

        for port in self.port_range:

            self.transport.send(
                ("255.255.255.255", port),
                P.JOIN,
                payload,
                reliable=False
            )

            if port != self.port:

                self.transport.send(
                    ("127.0.0.1", port),
                    P.JOIN,
                    payload,
                    reliable=False
                )

    def _targets(self):

        with self._lock:

            return [
                (member["ip"], member["port"])
                for member in self._members.values()
            ]

    def _member_list(self):

        with self._lock:

            members = [

                {
                    "id": self.my_id,
                    "ip": "",
                    "port": self.port,
                    "name": self.name
                }

            ]

            for peer_id, member in self._members.items():

                members.append({

                    "id": peer_id,
                    "ip": member["ip"],
                    "port": member["port"],
                    "name": member["name"]

                })

        return members

    def _add(self, peer_id, ip, port, name, session=None):
        """Insert or refresh a member. Returns True if it is new or restarted."""

        if peer_id == self.my_id:
            return False

        port = int(port)

        if not 1 <= port <= 65535:
            raise ValueError("Invalid peer port")

        old_addr = None

        with self._lock:

            old = self._members.get(peer_id)

            restarted = (
                old is not None
                and session is not None
                and old.get("session") is not None
                and old["session"] != session
            )

            if old is not None and old["port"] == port and not restarted:

                old["last_seen"] = time.monotonic()

                if name:
                    old["name"] = name

                if session is not None:
                    old["session"] = session

                return False

            if old is not None:

                old_addr = (
                    old["ip"],
                    old["port"]
                )

            self._members[peer_id] = {

                "ip": ip,
                "port": port,
                "name": name or f"peer{peer_id}",
                "last_seen": time.monotonic(),
                "session": session

            }

        if old_addr:
            self.transport.forget_peer(old_addr)

        return old is None or restarted

    def _remove(self, peer_id):

        with self._lock:

            member = self._members.pop(peer_id, None)

        if member is None:
            return

        self.transport.forget_peer(
            (member["ip"], member["port"])
        )

        self._fire(
            self.on_peer_dead,
            peer_id
        )

    def _fire(self, callback, *args):

        if callback is None:
            return

        try:

            callback(*args)

        except Exception:

            traceback.print_exc()

    # --------------------------------------------------
    # MESSAGE HANDLERS
    # --------------------------------------------------

    def _on_join(self, msg, addr):

        peer_id = msg.sender_id

        if peer_id == self.my_id:
            return

        info = self._decode(msg.payload)

        if int(info.get("id", peer_id)) != peer_id:
            return

        port = int(info.get("port", addr[1]))

        is_new = self._add(
            peer_id,
            addr[0],
            port,
            info.get("name"),
            info.get("session")
        )

        response = self._encode({

            "accepted": True,
            "members": self._member_list()

        })

        self.transport.send(
            (addr[0], port),
            P.JOIN_ACK,
            response,
            reliable=False
        )

        if is_new:

            self._fire(
                self.on_peer_joined,
                peer_id
            )

    def _on_join_ack(self, msg, addr):

        info = self._decode(msg.payload)

        if not info.get("accepted", True):

            print("Join rejected")

            return

        own_payload = self._join_payload()

        for member in info.get("members", []):

            peer_id = int(member["id"])

            if peer_id == self.my_id:
                continue

            ip = (

                addr[0]
                if peer_id == msg.sender_id or not member.get("ip")
                else member["ip"]

            )

            port = int(member["port"])

            is_new = self._add(
                peer_id,
                ip,
                port,
                member.get("name")
            )

            if is_new:

                if peer_id != msg.sender_id:

                    self.transport.send(
                        (ip, port),
                        P.JOIN,
                        own_payload,
                        reliable=False
                    )

                self._fire(
                    self.on_peer_joined,
                    peer_id
                )

        self._joined.set()

    def _on_heartbeat(self, msg, addr):

        peer_id = msg.sender_id

        with self._lock:

            member = self._members.get(peer_id)

            if member is not None:

                member["last_seen"] = time.monotonic()

                return

        if self._add(
            peer_id,
            addr[0],
            addr[1],
            None
        ):

            self._fire(
                self.on_peer_joined,
                peer_id
            )

    # --------------------------------------------------
    # BACKGROUND THREADS
    # --------------------------------------------------

    def _heartbeat_loop(self):

        while not self._stop_event.is_set():

            for addr in self._targets():

                self.transport.send(
                    addr,
                    P.HEARTBEAT,
                    b"{}",
                    reliable=False
                )

            self._stop_event.wait(self.hb_interval)

    def _monitor_loop(self):

        while not self._stop_event.wait(
            min(0.5, self.hb_interval)
        ):

            now = time.monotonic()

            with self._lock:

                dead = [

                    peer_id
                    for peer_id, member in self._members.items()

                    if now - member["last_seen"] > self.dead_after

                ]

            for peer_id in dead:
                self._remove(peer_id)