import os, sys, tempfile
sys.path.insert(0, os.path.dirname(__file__))
from node_helper import *
import storage as S

IDS = [1, 2, 3, 4]


def test_download():
    root = tempfile.mkdtemp()
    nodes = join_all(root, IDS, 6230)
    src = os.path.join(root, "src.bin")
    make_file(src, 2_500_000)
    m = nodes[1].fn.share(src, progress=lambda s: None)
    fid = m["file_id"]
    assert wait_until(lambda: all(fid in n.fn.manifests for n in nodes.values()), 5)

    dl = nodes[4].dl
    out = os.path.join(root, "out.bin")
    assert dl.download(fid, out, progress=lambda s: None, timeout=60)
    assert file_sha(out) == file_sha(src)
    remote = [p for p in dl.last_report["from"] if p != 4]
    assert len(remote) >= 2, dl.last_report
    print("multi-source download OK, chunks per peer:", dl.last_report["from"])

    # a corrupted replica must be detected and bypassed
    h0 = S.holders_for(fid, 0, IDS, 2)
    req = [p for p in IDS if p not in h0][0]
    nodes[h0[0]].fn.store.put(fid, 0, b"garbage")
    out2 = os.path.join(root, "out2.bin")
    assert nodes[req].dl.download(fid, out2, progress=lambda s: None, timeout=60)
    assert file_sha(out2) == file_sha(src)
    print("corrupted replica bypassed OK, failovers:", nodes[req].dl.last_report["failovers"])

    assert not nodes[4].dl.download("nosuchfile", out, progress=lambda s: None)
    print("unknown file rejected OK")
    stop_all(nodes)


if __name__ == "__main__":
    test_download()
    print("All transfer tests passed")
