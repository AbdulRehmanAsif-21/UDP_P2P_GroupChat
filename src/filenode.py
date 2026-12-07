"""FileNode: shares files, stores and serves chunks, keeps manifests + chunk table,
and keeps every chunk replicated on the right peers (re-replication, join takeover, hand-off)."""
import threading
import time
import traceback

import protocol as P
import storage as S

REPLICATION = 2
BATCH = 4              # chunks in flight at once while sharing
PUSH_BATCH = 8         # chunk pushes in flight at once while rebalancing
STORE_TIMEOUT = 15.0   # seconds to wait for a batch of CHUNK_STORED
SETTLE = 1.5           # wait this long after a membership change before rebalancing
OPS_PER_MSG = 12       # chunk updates per LOCATION_UPDATE (keeps the packet under 1024 bytes)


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
        self._pending_ops = {}     # file_id -> ops that arrived before the manifest
        self._rb_event = threading.Event()
        self._rb_lock = threading.Lock()
        self._rb_at = 0.0
        self._running = False

    # ---------------- background rebalancing ----------------
    def start(self):
        if self._running:
            return
        self._running = True
        threading.Thread(target=self._rebalance_loop, daemon=True).start()

    def stop(self):
        self._running = False

    def request_rebalance(self):
        self._rb_at = time.time()
        self._rb_event.set()

    def _rebalance_loop(self):
        while self._running:
            if not self._rb_event.wait(0.5):
                continue
            if time.time() - self._rb_at < SETTLE:   # let membership settle first
                time.sleep(0.2)
                continue
            self._rb_event.clear()
            try:
                self.rebalance()
            except Exception:
                traceback.print_exc()

    def rebalance(self):
        with self._rb_lock:
            for _ in range(2):          # pass 1 pushes copies, pass 2 drops surplus ones
                if not self._rebalance_pass():
                    break

    def _rebalance_pass(self):
        live = self.membership.live_ids()
        live_set = set(live)
        with self._lock:
            sizes = {fid: len(m["chunks"]) for fid, m in self.manifests.items()}
        jobs, drops = [], []
        for fid, n in sizes.items():
            for i in range(n):
                with self._lock:
                    cur = [h for h in self.holders.get((fid, i), []) if h in live_set]
                if not cur:
                    continue                       # nobody alive has it: nothing to copy from
                desired = S.holders_for(fid, i, live, self.r)
                missing = [d for d in desired if d not in cur]
                if missing:
                    if self.my_id == min(cur) and self.store.has(fid, i):
                        jobs += [(d, fid, i) for d in missing]
                elif self.my_id in cur and self.my_id not in desired:
                    drops.append((fid, i))
        changes = {}
        for peer, fid, i in self._push_all(jobs):
            self._note(changes, fid, i, "a", peer)
        for fid, i in drops:
            self.store.delete(fid, i)
            self._note(changes, fid, i, "r", self.my_id)
        self._publish_changes(changes)
        return bool(jobs)

    def hand_off(self, progress=print):
        """Graceful leave: give my chunks to the peers that stay, then tell everyone."""
        self._running = False
        with self._rb_lock:                  # wait for a running rebalance to finish
            others = [p for p in self.membership.live_ids() if p != self.my_id]
            if not others:
                return
            other_set = set(others)
            with self._lock:
                sizes = {fid: len(m["chunks"]) for fid, m in self.manifests.items()}
            jobs, mine = [], []
            for fid, n in sizes.items():
                for i in range(n):
                    if not self.store.has(fid, i):
                        continue
                    mine.append((fid, i))
                    with self._lock:
                        cur = [h for h in self.holders.get((fid, i), []) if h in other_set]
                    for d in S.holders_for(fid, i, others, self.r):
                        if d not in cur:
                            jobs.append((d, fid, i))
            if not mine:
                return
            progress(f"handing {len(mine)} chunks over to the remaining peers...")
            changes = {}
            for peer, fid, i in self._push_all(jobs):
                self._note(changes, fid, i, "a", peer)
            for fid, i in mine:
                self._note(changes, fid, i, "r", self.my_id)
            self._publish_changes(changes)
            time.sleep(0.5)                  # let the reliable layer deliver the updates
            progress("hand-off complete")

    # ---------------- pushing chunks / publishing table changes ----------------
    def _push_all(self, jobs):
        """jobs = [(peer, file_id, chunk)]. Returns the ones the peer confirmed."""
        confirmed = []
        for s in range(0, len(jobs), PUSH_BATCH):
            part = jobs[s:s + PUSH_BATCH]
            with self._lock:
                for peer, fid, i in part:       # forget old confirmations
                    self._stored.get((fid, i), set()).discard(peer)
            expected = {}
            for peer, fid, i in part:
                data = self.store.get(fid, i)
                if data is None:
                    continue
                sha = self.manifests[fid]["chunks"][i]["sha"]
                if self._push_chunk(peer, fid, i, sha, data):
                    expected.setdefault((fid, i), set()).add(peer)
            missing = self._wait_stored(expected, STORE_TIMEOUT)
            for key, peers in expected.items():
                for p in peers - missing.get(key, set()):
                    confirmed.append((p, key[0], key[1]))
        return confirmed

    @staticmethod
    def _note(changes, fid, i, kind, peer):
        changes.setdefault(fid, {}).setdefault(i, {"a": [], "r": []})[kind].append(peer)

    def _publish_changes(self, changes):
        for fid, per in changes.items():
            self._publish(fid, [{"c": i, "a": v["a"], "r": v["r"]}
                                for i, v in sorted(per.items())])

    def _publish(self, fid, ops):
        """Apply table changes locally and tell every other peer."""
        self._apply_ops(fid, ops)
        peers = [p for p in self.membership.live_ids() if p != self.my_id]
        for s in range(0, len(ops), OPS_PER_MSG):
            payload = P.to_json({"file_id": fid, "ops": ops[s:s + OPS_PER_MSG]})
            for pid in peers:
                try:
                    addr = self.membership.addr_of(pid)
                except KeyError:
                    continue
                self.transport.send(addr, P.LOCATION_UPDATE, payload)

    def _apply_ops(self, fid, ops):
        with self._lock:
            for op in ops:
                cur = self.holders.setdefault((fid, op["c"]), [])
                for p in op.get("a", []):
                    if p not in cur:
                        cur.append(p)
                for p in op.get("r", []):
                    if p in cur:
                        cur.remove(p)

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
            pending = self._pending_ops.pop(fid, [])
            if pending:                          # updates that beat the manifest here
                self._apply_ops(fid, pending)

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
            fid = info["file_id"]
            with self._lock:
                if fid in self.manifests:
                    self._apply_ops(fid, info["ops"])
                else:
                    self._pending_ops.setdefault(fid, []).extend(info["ops"])
            self.request_rebalance()             # maybe I am now a surplus holder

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
        """The lowest-id existing peer sends the newcomer the file list; everyone rebalances."""
        self.request_rebalance()
        others = [x for x in self.membership.live_ids() if x != peer_id]
        if not others or self.my_id != min(others):
            return
        with self._lock:
            files = [self._announce_of(fid) for fid in self.manifests]
        if files:
            self._send_blob_to(peer_id, P.FILE_LIST, P.to_json({"files": files}))

    def on_peer_dead(self, peer_id):
        self.request_rebalance()
