import os
import sys

sys.path.insert(
    0,
    os.path.dirname(__file__)
)

from helpers import make_peer, wait_until


PORTS = range(6200, 6204)


def test_join_leave_crash():

    peers = []

    try:

        # Create three peers

        p1 = make_peer(1, 6201, PORTS)
        peers.append(p1)

        p2 = make_peer(2, 6202, PORTS)
        peers.append(p2)

        p3 = make_peer(3, 6203, PORTS)
        peers.append(p3)

        # First peer: nobody answers

        assert not p1.mem.join(timeout=1.0)

        # Second peer joins

        assert p2.mem.join(timeout=5.0)

        # Third peer joins

        assert p3.mem.join(timeout=5.0)

        # All peers should discover everyone

        for peer in (p1, p2, p3):

            assert wait_until(

                lambda: peer.mem.live_ids() == [1, 2, 3],

                5

            ), peer.mem.summary()

        print("join OK: everyone sees [1, 2, 3]")

        # Graceful leave

        p3.mem.leave()

        for peer in (p1, p2):

            assert wait_until(

                lambda: peer.mem.live_ids() == [1, 2],

                3

            ), peer.mem.summary()

        print("graceful leave OK")

        # Simulate crash: no LEAVE message

        p2.mem.stop()
        p2.t.stop()

        assert wait_until(

            lambda: p1.mem.live_ids() == [1],

            6

        ), p1.mem.summary()

        assert 2 in p1.box["dead"]

        print("crash detected OK")

    finally:

        for peer in peers:

            peer.mem.stop()
            peer.t.stop()


if __name__ == "__main__":

    test_join_leave_crash()

    print("All membership tests passed")
