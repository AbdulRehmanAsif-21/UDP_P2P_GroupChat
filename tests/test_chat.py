import os
import sys

sys.path.insert(
    0,
    os.path.dirname(__file__)
)

from helpers import make_peer, wait_until

PORTS = range(6210, 6214)


def test_chat():
    peers = []
    try:
        # Create three peers
        p1 = make_peer(1, 6211, PORTS)
        peers.append(p1)

        p2 = make_peer(2, 6212, PORTS)
        peers.append(p2)

        p3 = make_peer(3, 6213, PORTS)
        peers.append(p3)

        # Join the network
        p1.mem.join(timeout=1.0)

        assert (
