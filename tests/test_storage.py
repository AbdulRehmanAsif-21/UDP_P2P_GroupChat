import sys, os, tempfile
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
import protocol as P
from storage import *


def make_file(size):
    fd, path = tempfile.mkstemp()
    os.write(fd, os.urandom(size))
    os.close(fd)
    return path


def test_manifest():
    path = make_file(2_500_000)
    m = make_manifest(path)
    assert m["size"] == 2_500_000
    assert len(m["chunks"]) == 39                      # ceil(2.5M / 64K)
    assert verify_chunk(m, 3, read_chunk(path, 3))
    assert not verify_chunk(m, 3, b"tampered")
    assert verify_file(path, m)
    assert len(m["file_id"]) == 16
    os.remove(path)
    print("manifest OK")


def test_holders():
    live = [1, 2, 3, 4]
    for i in range(50):
        h = holders_for("abc", i, live, 2)
        assert len(h) == 2 and len(set(h)) == 2
        assert h == holders_for("abc", i, list(reversed(live)), 2)  # same on every peer
    print("holders deterministic OK")


def test_no_peer_has_whole_file_and_balance():
    path = make_file(2_500_000)
    m = make_manifest(path)
    live = [1, 2, 3, 4]
    table = holders_table(m, live, 2)
    count = {p: 0 for p in live}
    for hs in table.values():
        for p in hs:
            count[p] += 1
    print("chunks per peer:", count, "of", len(m["chunks"]))
    assert all(c < len(m["chunks"]) for c in count.values())   # nobody has everything
    assert all(c > 0 for c in count.values())
    os.remove(path)
    print("placement OK")


def test_minimal_reshuffle():
    live = [1, 2, 3, 4]
    changed = 0
    for i in range(200):
        before = set(holders_for("f", i, live, 2))
        after = set(holders_for("f", i, live + [5], 2))
        if before != after:
            changed += 1
            assert 5 in after       # only the newcomer can take over a chunk
    print(f"after join, {changed}/200 chunks moved (all to the new peer)")


def test_store():
    d = tempfile.mkdtemp()
    s = ChunkStore(d)
    assert s.get("f", 0) is None and not s.has("f", 0)
    s.put("f", 0, b"hello"); s.put("f", 2, b"world")
    assert s.get("f", 0) == b"hello" and s.has("f", 2)
    assert s.chunks_of("f") == [0, 2]
    s.delete("f", 0)
    assert s.chunks_of("f") == [2]
    print("chunk store OK")


if __name__ == "__main__":
    test_manifest(); test_holders(); test_no_peer_has_whole_file_and_balance()
    test_minimal_reshuffle(); test_store()
    print("All storage tests passed")