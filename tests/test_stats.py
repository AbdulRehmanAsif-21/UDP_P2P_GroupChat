import csv
import os
import sys
import tempfile
import time
from types import SimpleNamespace

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))
from stats import StatsLogger


def test_stats_logger():
    d = tempfile.mkdtemp()
    t = SimpleNamespace(stats={"sent": 5, "retransmits": 1})
    mem = SimpleNamespace(live_ids=lambda: [1, 2])
    store = SimpleNamespace(total_bytes=lambda: 1234)
    log = StatsLogger(d, t, mem, store, interval=0.2)
    log.start()
    time.sleep(1.0)
    t.stats["sent"] = 9
    time.sleep(0.6)
    log.log_download({"file": "a.bin", "ok": True, "seconds": 1.5, "bytes": 100,
                      "failovers": 2, "from": {1: 3, 2: 4}})
    log.stop()
    time.sleep(0.4)
    with open(os.path.join(d, "stats.csv")) as f:
        rows = list(csv.DictReader(f))
    assert len(rows) >= 4, rows
    assert rows[0]["peers"] == "2" and rows[0]["stored_bytes"] == "1234"
    assert rows[-1]["sent"] == "9"
    with open(os.path.join(d, "downloads.csv")) as f:
        drows = list(csv.DictReader(f))
    assert len(drows) == 1 and drows[0]["file"] == "a.bin" and drows[0]["failovers"] == "2"
    print("stats logging OK")


if __name__ == "__main__":
    test_stats_logger()
    print("All stats tests passed")
