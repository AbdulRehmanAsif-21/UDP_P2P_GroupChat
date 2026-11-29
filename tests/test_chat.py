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
            p2.mem.join(timeout=5.0)
            and p3.mem.join(timeout=5.0)
        )

        for peer in (p1, p2, p3):

            assert wait_until(
                lambda: peer.mem.live_ids() == [1, 2, 3],
                5
            )

        # -----------------------------------
        # GROUP CHAT ORDER
        # -----------------------------------

        for i in range(20):

            p1.chat.send_group(f"msg {i}")

        expected = [
            f"[peer1] msg {i}"
            for i in range(20)
        ]

        for peer in (p2, p3):

            assert wait_until(
                lambda: peer.box["lines"] == expected,
                10
            ), peer.box["lines"]

        assert p1.box["lines"] == []

        print("group chat order OK")

        # -----------------------------------
        # CONCURRENT SENDERS
        # -----------------------------------

        for i in range(10):

            p2.chat.send_group(f"a{i}")
            p3.chat.send_group(f"b{i}")

        assert wait_until(

            lambda:
                sum(
                    line.startswith("[peer2]")
                    for line in p1.box["lines"]
                ) >= 10
                and
                sum(
                    line.startswith("[peer3]")
                    for line in p1.box["lines"]
                ) >= 10,

            10
        )

        a = [
            line
            for line in p1.box["lines"]
            if line.startswith("[peer2]")
        ]

        b = [
            line
            for line in p1.box["lines"]
            if line.startswith("[peer3]")
        ]

        assert a == [
            f"[peer2] a{i}"
            for i in range(10)
        ]

        assert b == [
            f"[peer3] b{i}"
            for i in range(10)
        ]

        print("concurrent senders OK")

        # -----------------------------------
        # PRIVATE MESSAGE
        # -----------------------------------

        n1 = len(p1.box["lines"])

        assert p2.chat.send_private(3, "secret")

        assert wait_until(

            lambda:
                "[private from peer2] secret"
                in p3.box["lines"],

            5
        )

        assert len(p1.box["lines"]) == n1

        print("private message OK")

    finally:

        for peer in peers:

            peer.mem.stop()
            peer.t.stop()


if __name__ == "__main__":

    test_chat()

    print("All chat tests passed")
