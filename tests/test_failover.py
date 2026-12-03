import os, sys, tempfile, threading, time
sys.path.insert(0, os.path.dirname(__file__))
from node_helper import *
import storage as S

IDS = [1, 2, 3, 4]


def test_kill_source_mid_download():
    root = tempfile.mkdtemp()
    nodes = join_all(root, IDS, 6240)
    src = os.path.join(root, "src.bin")
    make_file(src, 5_000_000)
    m = nodes[1].fn.share(src, progress=lambda s: None)
    fid = m["file_id"]
    assert wait_until(lambda: all(fid in n.fn.manifests for n in nodes.values()), 5)

    dl = nodes[4].dl
    out = os.path.join(root, "out.bin")
    result = {}
    th = threading.Thread(target=lambda: result.update(
        ok=dl.download(fid, out, progress=lambda s: None, timeout=60)))
    th.start()

    def started():
        job = dl._job
        return job is not None and len(job.done) >= 3
    wait_until(started, 10)
    nodes[2].mem.stop()
    nodes[2].t.stop()                       # peer 2 crashes while we download
    th.join(70)

    assert result.get("ok"), dl.last_report
    assert file_sha(out) == file_sha(src)
    print("peer 2 killed mid-download, file complete OK. failovers:",
          dl.last_report["failovers"], "chunks per peer:", dl.last_report["from"])
    stop_all({k: v for k, v in nodes.items() if k != 2})


def test_missing_chunks():
    root = tempfile.mkdtemp()
    nodes = join_all(root, IDS, 6250)
    src = os.path.join(root, "src.bin")
    make_file(src, 1_000_000)
    m = nodes[1].fn.share(src, progress=lambda s: None)
    fid = m["file_id"]
    assert wait_until(lambda: all(fid in n.fn.manifests for n in nodes.values()), 5)
    h0 = S.holders_for(fid, 0, IDS, 2)
    req = nodes[[p for p in IDS if p not in h0][0]]

    nodes[h0[0]].fn.store.delete(fid, 0)            # one replica lost chunk 0
    out1 = os.path.join(root, "o1.bin")
    assert req.dl.download(fid, out1, progress=lambda s: None, timeout=60)
    assert file_sha(out1) == file_sha(src)
    print("one replica lost a chunk: download still OK")

    nodes[h0[1]].fn.store.delete(fid, 0)            # now both replicas lost it
    out2 = os.path.join(root, "o2.bin")
    assert not req.dl.download(fid, out2, progress=lambda s: None, timeout=60)
    assert not os.path.exists(out2) and not os.path.exists(out2 + ".part")
    print("no replica left: clean failure, no partial file OK")
    stop_all(nodes)


if __name__ == "__main__":
    test_kill_source_mid_download()
    test_missing_chunks()
    print("All failover tests passed")
