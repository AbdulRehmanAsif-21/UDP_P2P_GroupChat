import hashlib
import os
import sys
from types import SimpleNamespace

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import protocol as P
import storage as S
from reliable import ReliableTransport
from membership import Membership
from filenode import FileNode
from transfer import Downloader
from helpers import wait_until


def make_node(pid, port, root, port_range, rebalance=False):
    ref = SimpleNamespace()

    def on_message(msg, addr):
        if msg.msg_type in (P.JOIN, P.JOIN_ACK, P.LEAVE, P.HEARTBEAT):
            ref.mem.handle(msg, addr)
        elif msg.msg_type in (P.STORE_CHUNK, P.CHUNK_STORED, P.CHUNK_REQUEST,
                          P.CHUNK_ERROR, P.LOCATION_UPDATE):
            ref.fn.handle(msg, addr)

    def on_blob(mt, sender, stream, data, addr):
        if not ref.dl.on_blob(mt, sender, stream, data, addr):   # my own request?
            ref.fn.on_blob(mt, sender, stream, data, addr)

    def peer_dead(pid_):
        ref.dl.on_peer_dead(pid_)
        ref.fn.on_peer_dead(pid_)

    t = ReliableTransport(pid, port, on_message, on_blob,
                          lambda a: ref.mem.peer_unreachable(a))
    ref.mem = Membership(pid, port, f"peer{pid}", t,
                         lambda i: ref.fn.on_peer_joined(i), peer_dead,
                         port_range=port_range, heartbeat_interval=0.3, dead_after=1.5)
    ref.fn = FileNode(pid, t, ref.mem, S.ChunkStore(os.path.join(root, f"store{pid}")))
    ref.dl = Downloader(pid, t, ref.mem, ref.fn)
    t.start()
    if rebalance:
        ref.fn.start()
    return SimpleNamespace(t=t, mem=ref.mem, fn=ref.fn, dl=ref.dl)


def join_all(root, ids, base, rebalance=False):
    """Start one node per id on port base+id and wait until everyone sees everyone."""
    pr = range(base, base + 8)
    nodes = {i: make_node(i, base + i, root, pr, rebalance) for i in ids}
    nodes[ids[0]].mem.join(timeout=1.0)
    for i in ids[1:]:
        assert nodes[i].mem.join(timeout=5.0)
    for n in nodes.values():
        assert wait_until(lambda: n.mem.live_ids() == sorted(ids), 5)
    return nodes


def stop_all(nodes):
    for n in nodes.values():
        n.fn.stop()
        n.mem.stop()
        n.t.stop()


def make_file(path, size):
    with open(path, "wb") as f:
        f.write(os.urandom(size))


def file_sha(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()
