"""Trade-off experiments for the report (the conflicting requirements in the assignment).

  1. replication factor vs storage, network traffic and survival of a crash
  2. chat latency while a big file transfer is running

    python3 experiments/bench_tradeoffs.py                   # about 5-6 minutes
    python3 experiments/bench_tradeoffs.py --quick           # 1 trial per point
    python3 experiments/bench_tradeoffs.py --only chat       # replication | chat
"""
import csv
import os
import sys
import tempfile
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))
sys.path.insert(0, os.path.join(ROOT, "tests"))
import protocol as P
from node_helper import make_node, join_all, stop_all, make_file, file_sha
from helpers import wait_until
from chat import Chat

RESULTS = os.path.join(ROOT, "report", "results")
FIGURES = os.path.join(ROOT, "report", "figures")
DL_ID = 6
_base = [7800]


def next_base():
    b = _base[0]
    _base[0] += 10
    return b


def stat(t, *names):
    for n in names:
        if n in t.stats:
            return t.stats[n]
    return 0


def mtype(msg):
    """Message type, whatever the field is called in protocol.py."""
    for name in ("msg_type", "type"):
        if hasattr(msg, name):
            return getattr(msg, name)
    return None


def mean(rows, key):
    vals = [r[key] for r in rows]
    return sum(vals) / len(vals) if vals else 0.0


def safe(fn, *args):
    try:
        return fn(*args)
    except Exception:
        import traceback
        print("  trial failed:")
        traceback.print_exc()
        return None


# ---------------- experiment 1: replication factor ----------------
def replication_trial(r):
    base = next_base()
    root = tempfile.mkdtemp()
    nodes = join_all(root, [1, 2, 3, 4], base)       # rebalancing is off: only replication protects the data
    killed = set()
    try:
        for n in nodes.values():
            n.fn.r = r
        src = os.path.join(root, "src.bin")
        size = 2_500_000
        make_file(src, size)
        before = sum(stat(n.t, "bytes_sent", "bytes") for n in nodes.values())
        t0 = time.time()
        m = nodes[1].fn.share(src, progress=lambda s: None)
        share_s = time.time() - t0
        traffic = sum(stat(n.t, "bytes_sent", "bytes") for n in nodes.values()) - before
        stored = sum(n.fn.store.total_bytes() for n in nodes.values())
        fid = m["file_id"]

        nodes[DL_ID] = make_node(DL_ID, base + DL_ID, root, range(base, base + 8))
        if not nodes[DL_ID].mem.join(timeout=5.0):
            raise RuntimeError("downloader could not join")
        if not wait_until(lambda: fid in nodes[DL_ID].fn.manifests, 8):
            raise RuntimeError("downloader never got the file list")
        victim = nodes[2]                              # one peer crashes before the download
        victim.fn.stop()
        victim.mem.stop()
        victim.t.stop()
        killed.add(2)
        out = os.path.join(root, "out.bin")
        ok = nodes[DL_ID].dl.download(fid, out, progress=lambda s: None, timeout=60)
        ok = bool(ok and os.path.exists(out) and file_sha(out) == file_sha(src))
        return {"share_s": round(share_s, 3), "stored_MB": round(stored / 1e6, 3),
                "traffic_MB": round(traffic / 1e6, 3), "survives_crash": int(ok)}
    finally:
        stop_all({k: v for k, v in nodes.items() if k not in killed})


def run_replication(trials):
    rows = []
    for r in (1, 2, 3):
        for k in range(trials):
            res = safe(replication_trial, r)
            if res:
                rows.append({"r": r, "trial": k + 1, **res})
                print(f"R={r} trial {k + 1}: share {res['share_s']:.2f} s, stored {res['stored_MB']:.2f} MB, "
                      f"traffic {res['traffic_MB']:.2f} MB, survives crash={res['survives_crash']}")
    return rows


# ---------------- experiment 2: chat latency during a file transfer ----------------
def chat_trial(loaded, n_msgs=100, interval=0.1):
    base = next_base()
    root = tempfile.mkdtemp()
    nodes = join_all(root, [1, 2, 3, 4], base)
    lat = []
    lock = threading.Lock()

    def make_display():
        def show(line):
            now = time.time()
            try:
                tag, _seq, ts = line.split("] ", 1)[1].split()
                if tag != "ping":
                    return
                with lock:
                    lat.append((now - float(ts)) * 1000.0)
            except Exception:
                return
        return show

    chats = {}
    for pid in (1, 2, 3, 4):
        node = nodes[pid]
        chats[pid] = Chat(pid, node.t, node.mem, on_display=make_display())
        old = node.t.on_message

        def route(msg, addr, old=old, chat=chats[pid]):
            if mtype(msg) in (getattr(P, "CHAT", None), getattr(P, "PRIVATE_MSG", None),
                              getattr(P, "CHAT_PRIVATE", None)):
                chat.handle(msg, addr)
            else:
                old(msg, addr)
        node.t.on_message = route

    stop = threading.Event()
    done = [0]
    try:
        src = os.path.join(root, "src.bin")
        size = 4_000_000
        make_file(src, size)
        fid = nodes[1].fn.share(src, progress=lambda s: None)["file_id"]
        th = None
        t_start = time.time()
        if loaded:
            nodes[DL_ID] = make_node(DL_ID, base + DL_ID, root, range(base, base + 8))
            if not nodes[DL_ID].mem.join(timeout=5.0):
                raise RuntimeError("downloader could not join")
            if not wait_until(lambda: fid in nodes[DL_ID].fn.manifests, 8):
                raise RuntimeError("downloader never got the file list")
            dl = nodes[DL_ID].dl
            out = os.path.join(root, "out.bin")

            def loop():
                while not stop.is_set():
                    if dl.download(fid, out, progress=lambda s: None, timeout=60):
                        done[0] += 1
            th = threading.Thread(target=loop, daemon=True)
            th.start()
            time.sleep(0.5)
            t_start = time.time()
        for i in range(n_msgs):
            chats[1].send_group(f"ping {i} {time.time()}")
            time.sleep(interval)
        elapsed = time.time() - t_start
        time.sleep(2.0)                              # late messages
        stop.set()
        if th:
            th.join(70)
        with lock:
            vals = sorted(lat)
        expected = n_msgs * 3
        if not vals:
            raise RuntimeError("no chat message arrived")
        return {"condition": "under file transfer" if loaded else "idle",
                "delivered": len(vals), "expected": expected,
                "median_ms": round(vals[len(vals) // 2], 2),
                "p95_ms": round(vals[int(0.95 * (len(vals) - 1))], 2),
                "max_ms": round(vals[-1], 2),
                "file_MBps": round(done[0] * size / 1e6 / elapsed, 2) if loaded else 0.0}
    finally:
        stop.set()
        stop_all(nodes)


def run_chat(trials):
    rows = []
    for k in range(trials):
        for loaded in (False, True):
            res = safe(chat_trial, loaded)
            if res:
                rows.append({"trial": k + 1, **res})
                print(f"{res['condition']:>20} trial {k + 1}: median {res['median_ms']} ms, "
                      f"p95 {res['p95_ms']} ms, max {res['max_ms']} ms, "
                      f"delivered {res['delivered']}/{res['expected']}")
    return rows


# ---------------- output ----------------
def write_csv(name, rows):
    if not rows:
        return
    with open(os.path.join(RESULTS, name), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def tables(rep, chat):
    text = ""
    if rep:
        text += "\n**Replication factor R (2.5 MB file, 4 peers, then one peer crashes)**\n\n"
        text += "| R | Share time (s) | Data stored (MB) | Network traffic while sharing (MB) | Download survives 1 crash |\n"
        text += "|---:|---:|---:|---:|---:|\n"
        for r in sorted({x["r"] for x in rep}):
            rs = [x for x in rep if x["r"] == r]
            text += (f"| {r} | {mean(rs, 'share_s'):.2f} | {mean(rs, 'stored_MB'):.2f} | "
                     f"{mean(rs, 'traffic_MB'):.2f} | {sum(x['survives_crash'] for x in rs)}/{len(rs)} |\n")
    if chat:
        text += "\n**Chat latency, idle and during a file download (100 messages, 10 per second)**\n\n"
        text += "| Condition | Median (ms) | 95th percentile (ms) | Max (ms) | Delivered | File throughput (MB/s) |\n"
        text += "|---|---:|---:|---:|---:|---:|\n"
        for cond in ("idle", "under file transfer"):
            rs = [x for x in chat if x["condition"] == cond]
            if rs:
                text += (f"| {cond} | {mean(rs, 'median_ms'):.1f} | {mean(rs, 'p95_ms'):.1f} | "
                         f"{mean(rs, 'max_ms'):.1f} | {sum(x['delivered'] for x in rs)}/"
                         f"{sum(x['expected'] for x in rs)} | {mean(rs, 'file_MBps'):.2f} |\n")
    return text


def make_plots(rep, chat):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib is not installed, so no figures: sudo apt install python3-matplotlib")
        return
    os.makedirs(FIGURES, exist_ok=True)
    if rep:
        rs = sorted({x["r"] for x in rep})
        fig, ax = plt.subplots(figsize=(6, 4))
        ax.plot(rs, [mean([x for x in rep if x["r"] == r], "stored_MB") for r in rs],
                marker="o", label="data stored on all peers (MB)")
        ax.plot(rs, [mean([x for x in rep if x["r"] == r], "traffic_MB") for r in rs],
                marker="s", label="network traffic while sharing (MB)")
        ax.set_xticks(rs)
        ax.set_xlabel("Replication factor R")
        ax.set_ylabel("MB (2.5 MB file)")
        ax.set_title("Cost of replication")
        ax.grid(True, alpha=0.3)
        ax.legend()
        fig.tight_layout()
        fig.savefig(os.path.join(FIGURES, "fig_replication.png"), dpi=150)
        plt.close(fig)
    if chat:
        conds = ["idle", "under file transfer"]
        keys = [("median_ms", "median"), ("p95_ms", "95th percentile"), ("max_ms", "maximum")]
        fig, ax = plt.subplots(figsize=(6, 4))
        width = 0.25
        for j, (key, label) in enumerate(keys):
            vals = [mean([x for x in chat if x["condition"] == c] or [{key: 0}], key) for c in conds]
            ax.bar([i + j * width for i in range(2)], vals, width, label=label)
        ax.set_xticks([i + width for i in range(2)])
        ax.set_xticklabels(conds)
        ax.set_ylabel("Chat latency (ms)")
        ax.set_title("Chat latency with and without a file transfer")
        ax.legend()
        fig.tight_layout()
        fig.savefig(os.path.join(FIGURES, "fig_chat_latency.png"), dpi=150)
        plt.close(fig)
    print("figures written to", FIGURES)


def main():
    trials = 1 if "--quick" in sys.argv else 3
    only = sys.argv[sys.argv.index("--only") + 1] if "--only" in sys.argv else None
    os.makedirs(RESULTS, exist_ok=True)
    rep = run_replication(trials) if only in (None, "replication") else []
    chat = run_chat(trials) if only in (None, "chat") else []
    write_csv("tradeoff_replication.csv", rep)
    write_csv("tradeoff_chat.csv", chat)
    text = tables(rep, chat)
    with open(os.path.join(RESULTS, "tradeoff_summary.md"), "w") as f:
        f.write(text)
    print(text)
    make_plots(rep, chat)


if __name__ == "__main__":
    main()
