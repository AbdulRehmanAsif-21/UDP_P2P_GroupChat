"""Reliability benchmarks for the report.

    python3 experiments/bench_reliable.py           # full run, takes a few minutes
    python3 experiments/bench_reliable.py --quick   # 1 trial per point, to check it works
"""
import csv
import hashlib
import os
import sys
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))
import protocol as P
import reliable
from reliable import ReliableTransport

RESULTS = os.path.join(ROOT, "report", "results")
FIGURES = os.path.join(ROOT, "report", "figures")
TIMEOUT = 120.0
FIELDS = ["experiment", "param", "trial", "seconds", "goodput_kBps",
          "packets_sent", "retransmits", "ok"]
_port = [7100]


def stat(t, *names):
    for n in names:
        if n in t.stats:
            return t.stats[n]
    return 0


def one_transfer(size, loss):
    """Send `size` random bytes from peer 1 to peer 2 over UDP on localhost."""
    port = _port[0]
    _port[0] += 2
    box = {}
    done = threading.Event()

    def on_blob(msg_type, sender, stream, data, addr):
        box["data"] = data
        done.set()

    def on_dead(addr):
        box["dead"] = True
        done.set()

    rx = ReliableTransport(2, port + 1, lambda m, a: None, on_blob, on_dead, loss_rate=loss)
    tx = ReliableTransport(1, port, lambda m, a: None, lambda *a: None, on_dead, loss_rate=loss)
    rx.start()
    tx.start()
    payload = os.urandom(size)
    t0 = time.time()
    tx.send_blob(("127.0.0.1", port + 1), P.CHUNK_DATA, payload, 5)
    finished = done.wait(TIMEOUT)
    secs = max(time.time() - t0, 1e-6)
    ok = bool(finished and box.get("data") is not None and
              hashlib.sha256(box["data"]).digest() == hashlib.sha256(payload).digest())
    row = {"seconds": round(secs, 3),
           "goodput_kBps": round(size / 1024 / secs, 1),
           "packets_sent": stat(tx, "sent", "packets_sent"),
           "retransmits": stat(tx, "retransmits", "retransmissions"),
           "ok": int(ok)}
    tx.stop()
    rx.stop()
    time.sleep(0.2)
    return row


def run(trials):
    rows = []
    # Experiment 1: transfer of 512 KB at different packet-loss rates (both directions)
    for loss in (0.0, 0.05, 0.10, 0.20, 0.30):
        for k in range(trials):
            r = one_transfer(512 * 1024, loss)
            rows.append({"experiment": "loss", "param": int(loss * 100), "trial": k + 1, **r})
            print(f"loss {int(loss * 100):>2}%  trial {k + 1}: {r['seconds']:>6.2f} s  "
                  f"{r['goodput_kBps']:>8.1f} kB/s  retransmits {r['retransmits']}  ok={r['ok']}")
    # Experiment 2: window size at 10% loss (window 1 = stop-and-wait)
    if hasattr(reliable, "WINDOW"):
        original = reliable.WINDOW
        for w in (1, 2, 4, 8, 16, 32):
            reliable.WINDOW = w
            for k in range(trials):
                r = one_transfer(128 * 1024, 0.10)
                rows.append({"experiment": "window", "param": w, "trial": k + 1, **r})
                print(f"window {w:>2}  trial {k + 1}: {r['seconds']:>6.2f} s  "
                      f"retransmits {r['retransmits']}  ok={r['ok']}")
        reliable.WINDOW = original
    else:
        print("reliable.py has no WINDOW constant - skipping the window experiment")
    return rows


def summarize(rows):
    groups = {}
    for r in rows:
        groups.setdefault((r["experiment"], r["param"]), []).append(r)
    out = []
    for (exp, param), rs in groups.items():
        n = len(rs)
        out.append({"experiment": exp, "param": param,
                    "seconds": sum(r["seconds"] for r in rs) / n,
                    "goodput": sum(r["goodput_kBps"] for r in rs) / n,
                    "retx": sum(r["retransmits"] for r in rs) / n,
                    "sent": sum(r["packets_sent"] for r in rs) / n,
                    "ok": f"{sum(r['ok'] for r in rs)}/{n}"})
    return out


def markdown_tables(summary):
    text = ""
    for exp, title, col in (("loss", "Packet loss (%)", "Loss"), ("window", "Window size (packets)", "Window")):
        rs = [r for r in summary if r["experiment"] == exp]
        if not rs:
            continue
        text += f"\n**{title}**\n\n"
        text += f"| {col} | Time (s) | Goodput (kB/s) | Retransmissions | Packets sent | Transfers correct |\n"
        text += "|---:|---:|---:|---:|---:|---:|\n"
        for r in rs:
            text += (f"| {r['param']} | {r['seconds']:.2f} | {r['goodput']:.0f} | "
                     f"{r['retx']:.0f} | {r['sent']:.0f} | {r['ok']} |\n")
    return text


def make_plots(summary):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib is not installed, so no figures: sudo apt install python3-matplotlib")
        return
    os.makedirs(FIGURES, exist_ok=True)

    def line(rows, key, xlabel, ylabel, title, fname):
        if not rows:
            return
        labels = [str(r["param"]) for r in rows]
        plt.figure(figsize=(6, 4))
        plt.plot(range(len(rows)), [r[key] for r in rows], marker="o")
        plt.xticks(range(len(rows)), labels)
        plt.xlabel(xlabel)
        plt.ylabel(ylabel)
        plt.title(title)
        plt.grid(True, alpha=0.3)
        plt.tight_layout()
        plt.savefig(os.path.join(FIGURES, fname), dpi=150)
        plt.close()

    loss = [r for r in summary if r["experiment"] == "loss"]
    win = [r for r in summary if r["experiment"] == "window"]
    line(loss, "seconds", "Packet loss (%)", "Transfer time (s)",
         "512 KB transfer time vs packet loss", "fig_loss_time.png")
    line(loss, "goodput", "Packet loss (%)", "Goodput (kB/s)",
         "Goodput vs packet loss", "fig_loss_goodput.png")
    line(loss, "retx", "Packet loss (%)", "Retransmissions",
         "Retransmissions vs packet loss", "fig_loss_retransmits.png")
    line(win, "seconds", "Window size (packets, 1 = stop-and-wait)", "Transfer time (s)",
         "128 KB transfer time vs window size (10% loss)", "fig_window_time.png")
    print("figures written to", FIGURES)


def main():
    trials = 1 if "--quick" in sys.argv else 3
    os.makedirs(RESULTS, exist_ok=True)
    rows = run(trials)
    with open(os.path.join(RESULTS, "reliability_raw.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        w.writerows(rows)
    summary = summarize(rows)
    text = markdown_tables(summary)
    with open(os.path.join(RESULTS, "reliability_summary.md"), "w") as f:
        f.write(text)
    print(text)
    make_plots(summary)
    if not all(r["ok"] for r in rows):
        print("WARNING: some transfers were not delivered correctly - look at the 'ok' column")


if __name__ == "__main__":
    main()
