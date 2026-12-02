"""FileNode: shares files, stores and serves chunks, keeps manifests + chunk table."""
import threading
import time

import protocol as P
import storage as S

REPLICATION = 2
BATCH = 4              # chunks in flight at once while sharing
STORE_TIMEOUT = 15.0   # seconds to wait for a batch of CHUNK_STORED


class FileNode:
    def __init__(self, my_id, transport, membership, store, r=REPLICATION):
        self.my_id = my_id
        self.transport = transport
        self.membership = membership
        self.store = store
        self.r = r
        self.manifests = {}        # file_id -> manifest
        self.holders = {}          # (file_id, chunk) -> [peer ids]
        self.on_chunk_error = None
        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)
        self._pending_store = {}   # (sender, stream) -> (file_id, chunk, sha)
        self._stored = {}          # (file_id, chunk) -> set(peer ids that confirmed)

    # ---------------- sharing a file ----------------
    def share(self, path, progress=print):
        manifest = S.make_manifest(path)
        fid = manifest["file_id"]
        n = len(manifest["chunks"])
        table = S.holders_table(manifest, self.membership.live_ids(), self.r)
        with self._lock:
            for key in [k for k in self._stored if k[0] == fid]:
                del self._stored[key]

        for start in range(0, n, BATCH):
            expected = {}
            for c in manifest["chunks"][start:start + BATCH]:
                i = c["i"]
                data = S.read_chunk(path, i, manifest["chunk_size"])
                for h in list(table[(fid, i)]):
                    if h == self.my_id:
                        self.store.put(fid, i, data)
                    elif self._push_chunk(h, fid, i, c["sha"], data):
                        expected.setdefault((fid, i), set()).add(h)
                    else:
                        table[(fid, i)].remove(h)
            for key, peers in self._wait_stored(expected, STORE_TIMEOUT).items():
                for h in peers:
                    if h in table[key]:
                        table[key].remove(h)
            progress(f"stored chunks {min(start + BATCH, n)}/{n}")

        for i in range(n):
            if not table[(fid, i)]:
                raise RuntimeError(f"chunk {i} could not be stored on any peer")

        announce = dict(manifest)
        announce["holders"] = [table[(fid, i)] for i in range(n)]
        self._register(announce)
        payload = P.to_json(announce)
        for pid in self.membership.live_ids():
            if pid != self.my_id:
                self._send_blob_to(pid, P.FILE_ANNOUNCE, payload)
        progress(f"shared '{manifest['name']}' (id {fid}, {n} chunks)")
        return manifest

    def _push_chunk(self, peer_id, fid, i, sha, data):
        try:
            addr = self.membership.addr_of(peer_id)
        except KeyError:
            return False
        sid = self.transport.alloc_stream()
        info = {"file_id": fid, "chunk": i, "stream": sid, "sha": sha}
        self.transport.send(addr, P.STORE_CHUNK, P.to_json(info), stream=sid)
        self.transport.send_blob(addr, P.CHUNK_DATA, data, sid)
        return True

    def _send_blob_to(self, peer_id, msg_type, payload):
        try:
            addr = self.membership.addr_of(peer_id)
        except KeyError:
            return
        self.transport.send_blob(addr, msg_type, payload, P.STREAM_CONTROL)

    def _wait_stored(self, expected, timeout):
        """Wait until every expected holder confirmed. Returns what is still missing."""
        end = time.time() + timeout
        with self._cond:
            while True:
                missing = {}
                for key, peers in expected.items():
                    left = peers - self._stored.get(key, set())
                    if left:
                        missing[key] = left
                if not missing:
                    return {}
                live = set(self.membership.live_ids())
                if not any(peers & live for peers in missing.values()):
                    return missing              # everyone we wait for is gone
                remaining = end - time.time()
                if remaining <= 0:
                    return missing
                self._cond.wait(min(remaining, 0.5))

    # ---------------- table helpers ----------------
    def _register(self, ann):
        fid = ann["file_id"]
        with self._lock:
            if fid in self.manifests:
                return
            self.manifests[fid] = {k: v for k, v in ann.items() if k != "holders"}
            for i, hs in enumerate(ann.get("holders", [])):
                self.holders[(fid, i)] = list(hs)

    def _announce_of(self, fid):
        ann = dict(self.manifests[fid])
        ann["holders"] = [list(self.holders.get((fid, i), []))
                          for i in range(len(ann["chunks"]))]
        return ann

    def live_holders(self, file_id, chunk):
        live = set(self.membership.live_ids())
        with self._lock:
            return [h for h in self.holders.get((file_id, chunk), []) if h in live]

    def files(self):
        with self._lock:
            return [{"file_id": f, "name": m["name"], "size": m["size"],
                     "chunks": len(m["chunks"])} for f, m in self.manifests.items()]

    def find(self, key):
        with self._lock:
            if key in self.manifests:
                return key
            for f, m in self.manifests.items():
                if m["name"] == key:
                    return f
        return None

    # ---------------- incoming messages ----------------
    def handle(self, msg, addr):
        info = P.from_json(msg.payload)
        if msg.msg_type == P.STORE_CHUNK:
            with self._lock:
                self._pending_store[(msg.sender_id, msg.stream)] = (
                    info["file_id"], info["chunk"], info["sha"])
        elif msg.msg_type == P.CHUNK_STORED:
            with self._cond:
                self._stored.setdefault((info["file_id"], info["chunk"]), set()).add(msg.sender_id)
                self._cond.notify_all()
        elif msg.msg_type == P.CHUNK_REQUEST:
            self._serve(info, addr)
        elif msg.msg_type == P.CHUNK_ERROR:
            cb = self.on_chunk_error
            if cb:
                cb(info["file_id"], info["chunk"], msg.sender_id)
        elif msg.msg_type == P.LOCATION_UPDATE:
            with self._lock:
                self.holders[(info["file_id"], info["chunk"])] = list(info["holders"])

    def _serve(self, info, addr):
        data = self.store.get(info["file_id"], info["chunk"])
        if data is None:
            self.transport.send(addr, P.CHUNK_ERROR, P.to_json(
                {"file_id": info["file_id"], "chunk": info["chunk"], "reason": "not stored"}))
        else:
            self.transport.send_blob(addr, P.CHUNK_DATA, data, info["stream"])

    def on_blob(self, msg_type, sender, stream, data, addr):
        """Returns True if this blob was for FileNode, False if the Downloader should take it."""
        if msg_type == P.CHUNK_DATA:
            with self._lock:
                pend = self._pending_store.pop((sender, stream), None)
            if pend is None:
                return False
            fid, chunk, sha = pend
            if S.sha256_hex(data) != sha:
                self.transport.send(addr, P.CHUNK_ERROR, P.to_json(
                    {"file_id": fid, "chunk": chunk, "reason": "hash mismatch"}))
                return True
            self.store.put(fid, chunk, data)
            self.transport.send(addr, P.CHUNK_STORED, P.to_json({"file_id": fid, "chunk": chunk}))
            return True
        if msg_type == P.FILE_ANNOUNCE:
            self._register(P.from_json(data))
            return True
        if msg_type == P.FILE_LIST:
            for ann in P.from_json(data).get("files", []):
                self._register(ann)
            return True
        return False

    def on_peer_joined(self, peer_id):
        """Only the lowest-id existing peer answers a newcomer, so it gets one FILE_LIST."""
        others = [x for x in self.membership.live_ids() if x != peer_id]
        if not others or self.my_id != min(others):
            return
        with self._lock:
            files = [self._announce_of(fid) for fid in self.manifests]
        if files:
            self._send_blob_to(peer_id, P.FILE_LIST, P.to_json({"files": files}))
