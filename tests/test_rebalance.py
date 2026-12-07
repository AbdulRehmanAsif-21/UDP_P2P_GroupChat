import os, sys, tempfile
sys.path.insert(0, os.path.dirname(__file__))
from node_helper import *
import storage as S


def stores_of(nodes, ids, fid, i):
    return sorted(p for p in ids if nodes[p].fn.store.has(fid, i))


def settled(nodes, ids, fid, n):
    """Every chunk is stored on exactly the peers rendezvous hashing wants."""
    return all(stores_of(nodes, ids, fid, i) == sorted(S.holders_for(fid, i, ids, 2))
               for i in range(n))


def tables_agree(nodes, ids, fid, n):
    return all(sorted(nodes[p].fn.live_holders(fid, i)) == sorted(S.holders_for(fid, i, ids, 2))
               for p in ids for i in range(n))


def start_group(root, ids, base, size=1_500_000):
    nodes = join_all(root, ids, base, rebalance=True)
    src = os.path.join(root, "src.bin")
    make_file(src, size)
    m = nodes[ids[0]].fn.share(src, progress=lambda s: None)
    fid = m["file_id"]
    assert wait_until(lambda: all(fid in n.fn.manifests for n in nodes.values()), 5)
    assert settled(nodes, ids, fid, len(m["chunks"]))
    return nodes, m, src


def kill(node):
    node.fn.stop()
    node.mem.stop()
    node.t.stop()


def test_crash_rereplication():
    root = tempfile.mkdtemp()
    nodes, m, src = start_group(root, [1, 2, 3, 4], 6260)
    fid, n = m["file_id"], len(m["chunks"])

    kill(nodes[2])
    left = [1, 3, 4]
    assert wait_until(lambda: settled(nodes, left, fid, n), 40), \
        [stores_of(nodes, left, fid, i) for i in range(n)]
    for i in range(n):
        for p in left:
            if nodes[p].fn.store.has(fid, i):
                assert S.verify_chunk(m, i, nodes[p].fn.store.get(fid, i))
    assert wait_until(lambda: tables_agree(nodes, left, fid, n), 10)
    print("peer 2 crashed: every chunk is back on 2 live peers OK")

    kill(nodes[3])                                   # a second crash, right after
    left2 = [1, 4]
    assert wait_until(lambda: settled(nodes, left2, fid, n), 40)
    out = os.path.join(root, "out.bin")
    assert nodes[4].dl.download(fid, out, progress=lambda s: None, timeout=30)
    assert file_sha(out) == file_sha(src)
    print("second crash survived, whole file still available OK")
    stop_all({k: v for k, v in nodes.items() if k in left2})


def test_join_takeover():
    root = tempfile.mkdtemp()
    nodes, m, src = start_group(root, [1, 2, 3, 4], 6270)
    fid, n = m["file_id"], len(m["chunks"])

    p5 = make_node(5, 6275, root, range(6270, 6278), rebalance=True)
    nodes[5] = p5
    assert p5.mem.join(timeout=5.0)
    ids = [1, 2, 3, 4, 5]
    assert wait_until(lambda: settled(nodes, ids, fid, n), 40), \
        [stores_of(nodes, ids, fid, i) for i in range(n)]
    got = len(p5.fn.store.chunks_of(fid))
    assert 0 < got < n
    assert wait_until(lambda: tables_agree(nodes, ids, fid, n), 10)
    print(f"new peer took over {got}/{n} chunks, old holders dropped theirs OK")
    stop_all(nodes)


def test_graceful_handoff():
    root = tempfile.mkdtemp()
    nodes, m, src = start_group(root, [1, 2, 3, 4], 6280)
    fid, n = m["file_id"], len(m["chunks"])

    nodes[3].fn.hand_off(progress=lambda s: None)
    left = [1, 2, 4]
    assert settled(nodes, left, fid, n), "chunks must already be handed over when hand_off returns"
    nodes[3].mem.leave()
    nodes[3].t.stop()
    assert wait_until(lambda: tables_agree(nodes, left, fid, n), 10)
    print("graceful hand-off: replication never dropped OK")
    stop_all({k: v for k, v in nodes.items() if k in left})


if __name__ == "__main__":
    test_crash_rereplication()
    test_join_takeover()
    test_graceful_handoff()
    print("All rebalance tests passed")
