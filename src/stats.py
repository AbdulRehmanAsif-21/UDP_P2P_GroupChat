"""Periodic statistics logging to CSV files (used for the report graphs)."""
import csv
import json
import os
import threading
import time


class StatsLogger:
    """Writes <data_dir>/stats.csv (one row per interval) and <data_dir>/downloads.csv."""

    def __init__(self, data_dir, transport, membership, store, interval=1.0):
        os.makedirs(data_dir, exist_ok=True)
        self.stats_path = os.path.join(data_dir, "stats.csv")
        self.downloads_path = os.path.join(data_dir, "downloads.csv")
        self.transport = transport
        self.membership = membership
        self.store = store
        self.interval = interval
        self._running = False
        self._lock = threading.Lock()

    def start(self):
        if self._running:
            return
        self._running = True
        threading.Thread(target=self._loop, daemon=True).start()

    def stop(self):
        self._running = False

    def _row(self, t0):
        row = {"t": round(time.time() - t0, 2),
               "peers": len(self.membership.live_ids()),
               "stored_bytes": self.store.total_bytes()}
        try:
            row.update(self.transport.stats)
        except RuntimeError:        # dict changed while copying: skip the counters this second
            pass
        return row

    def _loop(self):
        t0 = time.time()
        with open(self.stats_path, "w", newline="") as f:
            writer = None
            while self._running:
                try:
                    row = self._row(t0)
                    if writer is None:
                        writer = csv.DictWriter(f, fieldnames=list(row), extrasaction="ignore")
                        writer.writeheader()
                    writer.writerow(row)
                    f.flush()
                except Exception:
                    pass
                time.sleep(self.interval)

    def log_download(self, report):
        """Append one finished download (Downloader.last_report) to downloads.csv."""
        if not report:
            return
        fields = ["time", "file", "ok", "seconds", "bytes", "failovers", "chunks_per_peer"]
        row = {"time": time.strftime("%Y-%m-%d %H:%M:%S"),
               "file": report.get("file"),
               "ok": int(bool(report.get("ok"))),
               "seconds": report.get("seconds"),
               "bytes": report.get("bytes"),
               "failovers": report.get("failovers"),
               "chunks_per_peer": json.dumps(report.get("from", {}))}
        with self._lock:
            new = not os.path.exists(self.downloads_path)
            with open(self.downloads_path, "a", newline="") as f:
                w = csv.DictWriter(f, fieldnames=fields)
                if new:
                    w.writeheader()
                w.writerow(row)
