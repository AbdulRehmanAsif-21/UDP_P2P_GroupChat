import os
import sys
import time

from types import SimpleNamespace


sys.path.insert(
    0,
    os.path.join(os.path.dirname(__file__), "..", "src")
)

import protocol as P

from reliable import ReliableTransport
from membership import Membership
from chat import Chat


def wait_until(condition, timeout):

    end = time.time() + timeout

    while time.time() < end:

        if condition():
            return True

        time.sleep(0.05)

    return False


def make_peer(pid, port, port_range):

    box = {
        "joined": [],
        "dead": [],
        "lines": []
    }

    ref = SimpleNamespace(
        mem=None,
        chat=None
    )

    def on_message(msg, addr):

        if msg.msg_type in (
            P.JOIN,
            P.JOIN_ACK,
            P.LEAVE,
            P.HEARTBEAT
        ):

            ref.mem.handle(msg, addr)

        elif msg.msg_type in (
            P.CHAT,
            P.CHAT_PRIVATE
        ):

            ref.chat.handle(msg, addr)

    transport = ReliableTransport(
        pid,
        port,
        on_message,
        lambda *args: None,
        lambda addr: ref.mem.peer_unreachable(addr)
    )

    ref.mem = Membership(
        pid,
        port,
        f"peer{pid}",
        transport,

        lambda peer_id: box["joined"].append(peer_id),
        lambda peer_id: box["dead"].append(peer_id),

        port_range=port_range,
        heartbeat_interval=0.3,
        dead_after=1.5
    )

    ref.chat = Chat(
        pid,
        transport,
        ref.mem,
        on_display=box["lines"].append
    )

    transport.start()

    return SimpleNamespace(
        t=transport,
        mem=ref.mem,
        chat=ref.chat,
        box=box
    )
