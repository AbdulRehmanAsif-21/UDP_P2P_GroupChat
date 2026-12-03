import os, sys, tempfile
from types import SimpleNamespace
sys.path.insert(0, os.path.dirname(__file__))
from helpers import wait_until           # also puts ../src on sys.path
import protocol as P
import storage as S
from reliable import ReliableTransport
from membership import Membership
from filenode import FileNode

PORTS = range(6220, 6226)


def make_node(pid, port, root):
    ref = SimpleNamespace()
    box = {"blobs": []}

    def on_message(msg, addr):
        if msg.msg_type in (P.JOIN, P.JOIN_ACK, P.LEAVE, P.HEARTBEAT):
            ref.mem.handle(msg, addr)
        elif msg.msg_type in (P.STORE_CHUNK, P.CHUNK_STORED, P.CHUNK_REQUEST,
                          P.CHUNK_ERROR, P.LOCATION_UPDATE):
            ref.fn.handle(msg, addr)

    def on_blob(mt, sender, stream, data, addr):
        if not ref.fn.on_blob(mt, sender, stream, data, addr):
            box["blobs"].append((sender, stream, data))

    t = ReliableTransport(pid, port, on_message, on_blob,
                          lambda a: ref.mem.peer_unreachable(a))
    ref.mem = Membership(pid, port, f"peer{pid}", t, lambda i: ref.fn.on_peer_joined(i),
                         lambda i: None, port_range=PORTS,
                         heartbeat_interval=0.3, dead_after=1.5)
    ref.fn = FileNode(pid, t, ref.mem, S.ChunkStore(os.path.join(root, f"store{pid}")))
    t.start()
    return SimpleNamespace(t=t, mem=ref.mem, fn=ref.fn, box=box)


def request(req, target_id, fid, i):
    sid = req.t.alloc_stream()
    req.t.send(req.mem.addr_of(target_id), P.CHUNK_REQUEST,
               P.to_json({"file_id": fid, "chunk": i, "stream": sid}))
    return sid


def test_filenode():
    root = tempfile.mkdtemp()
    nodes = {i: make_node(i, 6220 + i, root) for i in (1, 2, 3, 4)}
    nodes[1].mem.join(timeout=1.0)
    for i in (2, 3, 4):
        assert nodes[i].mem.join(timeout=5.0)
    for n in nodes.values():
        assert wait_until(lambda: n.mem.live_ids() == [1, 2, 3, 4], 5)

    path = os.path.join(root, "data.bin")
    with open(path, "wb") as f:
        f.write(os.urandom(2_500_000))
    m = nodes[1].fn.share(path, progress=lambda s: None)
    fid, n_chunks = m["file_id"], len(m["chunks"])

    # every chunk is on exactly the 2 peers rendezvous hashing picked, with correct bytes
    for i in range(n_chunks):
        have = sorted(p for p, n in nodes.items() if n.fn.store.has(fid, i))
        assert have == sorted(S.holders_for(fid, i, [1, 2, 3, 4], 2)), (i, have)
        for p in have:
            assert S.verify_chunk(m, i, nodes[p].fn.store.get(fid, i))
    for p, n in nodes.items():
        assert len(n.fn.store.chunks_of(fid)) < n_chunks, "a peer holds the whole file"
    print("share: all", n_chunks, "chunks on exactly 2 peers, nobody has the whole file")

    # everyone learns the manifest and the chunk table
    assert wait_until(lambda: all(fid in n.fn.manifests for n in nodes.values()), 5)
    assert nodes[4].fn.holders[(fid, 0)] == S.holders_for(fid, 0, [1, 2, 3, 4], 2)
    assert nodes[4].fn.find("data.bin") == fid
    print("announce OK")

    # serve a chunk
    h0 = S.holders_for(fid, 0, [1, 2, 3, 4], 2)
    non = [p for p in nodes if p not in h0]
    req = nodes[non[0]]
    sid = request(req, h0[0], fid, 0)
    assert wait_until(lambda: any(b[0] == h0[0] and b[1] == sid for b in req.box["blobs"]), 10)
    data = [b[2] for b in req.box["blobs"] if b[1] == sid][0]
    assert S.verify_chunk(m, 0, data)
    print("serve chunk OK")

    # chunk a peer does not have -> CHUNK_ERROR
    errs = []
    req.fn.on_chunk_error = lambda f, c, s: errs.append((f, c, s))
    request(req, non[1], fid, 0)
    assert wait_until(lambda: errs == [(fid, 0, non[1])], 5)
    print("chunk error OK")

    # late joiner gets the file list
    p5 = make_node(5, 6225, root)
    assert p5.mem.join(timeout=5.0)
    assert wait_until(lambda: fid in p5.fn.manifests, 8)
    assert p5.fn.holders[(fid, 3)] == S.holders_for(fid, 3, [1, 2, 3, 4], 2)
    print("late joiner FILE_LIST OK")

    for n in list(nodes.values()) + [p5]:
        n.mem.stop()
        n.t.stop()


if __name__ == "__main__":
    test_filenode()
    print("All filenode tests passed")
