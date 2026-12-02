"""Chunking, manifests, rendezvous-hash placement and the local chunk store."""
import hashlib
import os
import threading

import protocol as P


def sha256_hex(data):
    return hashlib.sha256(data).hexdigest()


# ---------------- manifest and chunk helpers ----------------
def make_manifest(path):
    """Read a file once and describe it (this is the FILE_ANNOUNCE payload)."""
    file_hash = hashlib.sha256()
    chunks = []
    with open(path, "rb") as f:
        i = 0
        while True:
            data = f.read(P.CHUNK_SIZE)
            if not data:
                break
            file_hash.update(data)
            chunks.append({"i": i, "sha": sha256_hex(data)})
            i += 1
    sha = file_hash.hexdigest()
    return {
        "file_id": sha[:16],
        "name": os.path.basename(path),
        "size": os.path.getsize(path),
        "chunk_size": P.CHUNK_SIZE,
        "sha": sha,
        "chunks": chunks,
    }


def read_chunk(path, index, chunk_size=P.CHUNK_SIZE):
    with open(path, "rb") as f:
        f.seek(index * chunk_size)
        return f.read(chunk_size)


def verify_chunk(manifest, index, data):
    return sha256_hex(data) == manifest["chunks"][index]["sha"]


def verify_file(path, manifest):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest() == manifest["sha"]


# ---------------- rendezvous hashing ----------------
def _score(peer_id, file_id, chunk):
    digest = hashlib.sha256(f"{peer_id}|{file_id}|{chunk}".encode()).digest()
    return int.from_bytes(digest[:8], "big")


def ranked_peers(file_id, chunk, live_ids):
    """All live peers, best first. Same answer on every peer."""
    return sorted(live_ids, key=lambda p: (-_score(p, file_id, chunk), p))


def holders_for(file_id, chunk, live_ids, r=2):
    """The r peers that should store this chunk."""
    return ranked_peers(file_id, chunk, live_ids)[:r]


def holders_table(manifest, live_ids, r=2):
    """{(file_id, chunk): [peer ids]} for every chunk of a file."""
    fid = manifest["file_id"]
    return {(fid, c["i"]): holders_for(fid, c["i"], live_ids, r)
            for c in manifest["chunks"]}


# ---------------- local chunk storage ----------------
class ChunkStore:
    """Chunks live on disk as <root>/<file_id>/<chunk>.bin"""

    def __init__(self, root):
        self.root = root
        self._lock = threading.Lock()
        os.makedirs(root, exist_ok=True)

    def _path(self, file_id, chunk):
        return os.path.join(self.root, file_id, f"{chunk}.bin")

    def put(self, file_id, chunk, data):
        path = self._path(file_id, chunk)
        with self._lock:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            tmp = path + ".tmp"
            with open(tmp, "wb") as f:
                f.write(data)
            os.replace(tmp, path)   # atomic: never leaves a half-written chunk

    def get(self, file_id, chunk):
        try:
            with open(self._path(file_id, chunk), "rb") as f:
                return f.read()
        except FileNotFoundError:
            return None

    def has(self, file_id, chunk):
        return os.path.exists(self._path(file_id, chunk))

    def delete(self, file_id, chunk):
        try:
            os.remove(self._path(file_id, chunk))
        except FileNotFoundError:
            pass

    def chunks_of(self, file_id):
        d = os.path.join(self.root, file_id)
        if not os.path.isdir(d):
            return []
        return sorted(int(n[:-4]) for n in os.listdir(d) if n.endswith(".bin"))

    def total_bytes(self):
        total = 0
        for dirpath, _, files in os.walk(self.root):
            total += sum(os.path.getsize(os.path.join(dirpath, f)) for f in files)
        return total
