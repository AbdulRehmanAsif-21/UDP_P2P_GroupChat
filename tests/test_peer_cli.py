import hashlib
import os
import subprocess
import sys
import tempfile
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
PEER = os.path.join(HERE, "..", "src", "peer.py")
BASE = 6300
RANGE = f"{BASE}-{BASE + 7}"


class Proc:
    def __init__(self, pid, root):
        self.id = pid
        cmd = [sys.executable, "-u", PEER, "--id", str(pid), "--port", str(BASE + pid),
               "--port-range", RANGE, "--data-dir", os.path.join(root, f"peer{pid}")]
        self.p = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                  stderr=subprocess.STDOUT, text=True, bufsize=1)
        self.lines = []
        self.lock = threading.Lock()
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        for line in self.p.stdout:
            with self.lock:
                self.lines.append(line.rstrip("\n"))

    def send(self, text):
        self.p.stdin.write(text + "\n")
        self.p.stdin.flush()

    def text(self):
        with self.lock:
            return "\n".join(self.lines)

    def wait_for(self, needle, timeout=15):
        end = time.time() + timeout
        while time.time() < end:
            if needle in self.text():
                return True
            time.sleep(0.1)
        return False


def sha(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def test_cli():
    root = tempfile.mkdtemp()
    procs = {}
    try:
        for i in (1, 2, 3, 4):
            procs[i] = Proc(i, root)
            marker = "no other peers found" if i == 1 else "joined the group"
            assert procs[i].wait_for(marker, 15), (i, procs[i].text())
        for p in procs.values():
            assert p.wait_for("(id 4) joined" if p.id != 4 else "(id 3) joined", 15), p.text()
        for i in (1, 2, 3):
            assert procs[i].wait_for("+ peer4 (id 4) joined", 15), procs[i].text()
        print("4 peers started and discovered each other OK")

        procs[1].send("hello everyone")
        for i in (2, 3, 4):
            assert procs[i].wait_for("[peer1] hello everyone", 10), procs[i].text()
        procs[2].send("/msg 3 psst")
        assert procs[3].wait_for("[private from peer2] psst", 10)
        time.sleep(1)
        assert "psst" not in procs[4].text()
        print("group chat and private message OK")

        src = os.path.join(root, "shared.bin")
        with open(src, "wb") as f:
            f.write(os.urandom(2_500_000))
        procs[1].send(f"/share {src}")
        assert procs[1].wait_for("shared 'shared.bin'", 60), procs[1].text()
        end = time.time() + 15
        while time.time() < end and "id=" not in procs[4].text():
            procs[4].send("/files")
            time.sleep(1)
        assert "shared.bin" in procs[4].text()
        print("share and announce OK")

        procs[4].send("/download shared.bin")
        assert procs[4].wait_for("saved to", 60), procs[4].text()
        assert sha(os.path.join(root, "peer4", "downloads", "shared.bin")) == sha(src)
        print("download OK")

        procs[2].send("/crash")
        for i in (1, 3, 4):
            assert procs[i].wait_for("(id 2) left or crashed", 15), procs[i].text()
        procs[3].send("/download shared.bin")
        assert procs[3].wait_for("saved to", 60), procs[3].text()
        assert sha(os.path.join(root, "peer3", "downloads", "shared.bin")) == sha(src)
        print("peer 2 crashed, download from the remaining replicas OK")
    finally:
        for p in procs.values():
            try:
                p.send("/quit")
            except Exception:
                pass
        time.sleep(1)
        for p in procs.values():
            if p.p.poll() is None:
                p.p.kill()


if __name__ == "__main__":
    test_cli()
    print("All CLI tests passed")
