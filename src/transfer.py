"""Multi-source chunk download with hash verification."""
import os
import random
import threading
import time

import protocol as P
import storage as S

PER_PEER = 2           # chunk requests in flight per source peer
CHUNK_TIMEOUT = 4.0    # (used in PR8) no reply this long -> try another replica
NO_SOURCE_GRACE = 3.0  # (used in PR8) no live holder this long -> give up
MAX_ROUNDS = 3         # (used in PR8) every holder failed a chunk this many times -> give up


class _Job:
    def __init__(self, manifest):
        self.m = manifest
        self.fid = manifest["file_id"]
        self.n = len(manifest["chunks"])
        self.done = set()
        self.inflight = {}     # chunk -> (peer, stream, deadline)
        self.by_stream = {}    # (peer, stream) -> chunk
        self.tried = {}        # chunk -> set(peers that failed this chunk)
        self.no_source = {}    # chunk -> time it first had no live holder
        self.rounds = {}       # chunk -> how many times all holders failed
        self.got_from = {}     # peer -> chunks received from it (my own id = local)
        self.failovers = 0


class Downloader:
    def __init__(self, my_id, transport, membership, filenode):
        self.my_id = my_id
        self.transport = transport
        self.mem = membership
        self.fn = filenode
        self.store = filenode.store
        self._cond = threading.Condition()
        self._job = None
        self._fh = None
        self.last_report = {}
        self.fn.on_chunk_error = self.on_chunk_error     # holder said "I don't have it"

    # ---------------- public API ----------------
    def download(self, file_id, out_path, progress=print, timeout=120.0):
        manifest = self.fn.manifests.get(file_id)
        if manifest is None:
            progress(f"unknown file {file_id}")
            return False
        with self._cond:
            if self._job is not None:
                progress("another download is already running")
                return False
            job = _Job(manifest)
            self._job = job
        part = out_path + ".part"
        t0 = time.time()
        ok = False
        try:
            with open(part, "wb") as f:
                f.truncate(manifest["size"])
            self._fh = open(part, "r+b")
            ok = self._run(job, progress, timeout)
        finally:
            with self._cond:
                self._job = None
                fh, self._fh = self._fh, None
            if fh:
                fh.close()
        if ok and not S.verify_file(part, manifest):
            progress("final file hash mismatch")
            ok = False
        if ok:
            os.replace(part, out_path)
        else:
            try:
                os.remove(part)
            except FileNotFoundError:
                pass
        secs = time.time() - t0
        self.last_report = {"file": manifest["name"], "ok": ok, "seconds": round(secs, 3),
                            "bytes": manifest["size"], "from": dict(job.got_from),
                            "failovers": job.failovers}
        if ok:
            progress(f"downloaded '{manifest['name']}' in {secs:.2f}s, chunks per peer: {job.got_from}")
        return ok

    def on_blob(self, msg_type, sender, stream, data, addr):
        """Returns True if this CHUNK_DATA answers one of my requests."""
        if msg_type != P.CHUNK_DATA:
            return False
        with self._cond:
            job = self._job
            if job is None:
                return False
            i = job.by_stream.pop((sender, stream), None)
            if i is None:
                return False
            job.inflight.pop(i, None)
            if i in job.done:
                return True
            if S.verify_chunk(job.m, i, data):
                self._write(job, i, data, sender)
            else:                                   # corrupted copy: use another holder
                job.tried.setdefault(i, set()).add(sender)
                job.failovers += 1
            self._cond.notify_all()
        return True

    # ---------------- main loop ----------------
    def _run(self, job, progress, timeout):
        end = time.time() + timeout
        step = max(1, job.n // 10)
        last = -1
        with self._cond:
            while len(job.done) < job.n:
                now = time.time()
                if now > end:
                    progress("download timed out")
                    return False
                self._expire(job, now)
                bad = self._schedule(job, now)
                if bad is not None:
                    progress(f"chunk {bad} has no working replica - giving up")
                    return False
                d = len(job.done)
                if d != last and (d % step == 0 or d == job.n):
                    progress(f"{d}/{job.n} chunks")
                    last = d
                self._cond.wait(0.1)
        return True

    def _schedule(self, job, now):
        """Request missing chunks. Returns the index of an unrecoverable chunk, else None."""
        load = {}
        for peer, _sid, _dl in job.inflight.values():
            load[peer] = load.get(peer, 0) + 1
        for i in range(job.n):
            if i in job.done or i in job.inflight:
                continue
            if self._take_local(job, i):
                continue
            cands = [h for h in self.fn.live_holders(job.fid, i) if h != self.my_id]
            if not cands:
                since = job.no_source.setdefault(i, now)
                if now - since > NO_SOURCE_GRACE:
                    return i
                continue
            job.no_source.pop(i, None)
            fresh = [h for h in cands if h not in job.tried.get(i, ())]
            if not fresh:                    # every live holder failed once: next round
                job.rounds[i] = job.rounds.get(i, 0) + 1
                if job.rounds[i] > MAX_ROUNDS:
                    return i
                job.tried[i] = set()
                fresh = cands
            best = min(fresh, key=lambda h: (load.get(h, 0), random.random()))
            if load.get(best, 0) >= PER_PEER:
                continue
            if self._request(job, i, best):
                load[best] = load.get(best, 0) + 1
        return None

    # ---------------- helpers (always called with self._cond held) ----------------
    def on_peer_dead(self, peer_id):
        """Membership says this peer crashed or left: re-queue what it owed me."""
        with self._cond:
            job = self._job
            if job is None:
                return
            for i, (peer, _sid, _dl) in list(job.inflight.items()):
                if peer == peer_id:
                    self._fail(job, i, peer)
            self._cond.notify_all()

    def on_chunk_error(self, file_id, chunk, sender):
        with self._cond:
            job = self._job
            if job is None or job.fid != file_id:
                return
            cur = job.inflight.get(chunk)
            if cur and cur[0] == sender:
                self._fail(job, chunk, sender)
                self._cond.notify_all()

    def _expire(self, job, now):
        for i, (peer, _sid, deadline) in list(job.inflight.items()):
            if now > deadline:
                self._fail(job, i, peer)

    def _fail(self, job, i, peer):
        """Forget this request and remember that this peer failed this chunk."""
        entry = job.inflight.pop(i, None)
        if entry:
            job.by_stream.pop((entry[0], entry[1]), None)
        job.tried.setdefault(i, set()).add(peer)
        job.failovers += 1

    def _take_local(self, job, i):
        data = self.store.get(job.fid, i)
        if data is None:
            return False
        if S.verify_chunk(job.m, i, data):
            self._write(job, i, data, self.my_id)
            return True
        self.store.delete(job.fid, i)       # my own copy is corrupt
        return False

    def _request(self, job, i, peer):
        try:
            addr = self.mem.addr_of(peer)
        except KeyError:
            return False
        sid = self.transport.alloc_stream()
        for _ in range(254):                # pick a stream id not already used with this peer
            if (peer, sid) not in job.by_stream:
                break
            sid = self.transport.alloc_stream()
        job.inflight[i] = (peer, sid, time.time() + CHUNK_TIMEOUT)
        job.by_stream[(peer, sid)] = i
        self.transport.send(addr, P.CHUNK_REQUEST,
                            P.to_json({"file_id": job.fid, "chunk": i, "stream": sid}))
        return True

    def _write(self, job, i, data, source):
        self._fh.seek(i * job.m["chunk_size"])
        self._fh.write(data)
        job.done.add(i)
        job.got_from[source] = job.got_from.get(source, 0) + 1
