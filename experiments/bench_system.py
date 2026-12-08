"""System experiments for the report.

    python3 experiments/bench_system.py                  # all three, takes about 8-10 minutes
    python3 experiments/bench_system.py --quick          # 1 trial per point
    python3 experiments/bench_system.py --only crash     # sources | crash | rerep
"""
import csv
import os
import sys
import tempfile
import threading
import time
import traceback

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "src"))
sys.path.insert(0, os.path.join(ROOT, "tests"))
import storage as S
from node_helper import make_node, join_all, stop_all, make_file, file_sha
from helpers import wait_until

RESULTS = os.path.join(ROOT, "report", "results")
FIGURES = os.path.join(ROOT, "report", "figures")
DL_ID = 6                      # the peer that downloads (it stores nothing)
_base = [7500]


def next_base():
    b = _base[0]
    _base[0] += 10
    return b


def mean(rows, key):
    vals = [r[key] for r in rows if r[key] != ""]
    return sum(vals) / len(vals) if vals else 0.0


def safe(fn, *args):
    try:
        return fn(*args)
    except Exception:
        print("  trial failed:")
        traceback.print_exc()
        return None


# ---------------- experiment A: download time vs number of sources ----------------
def sources_trial(n_sources, loss):
    base = next_base()
    root = tempfile.mkdtemp()
    nodes = join_all(root, list(range(1, n_sources + 1)), base)
    try:
        src = os.path.join(root, "src.bin")
        size = 2_500_000
        make_file(src, size)
        fid = nodes[1].fn.share(src, progress=lambda s: None)["file_id"]
        nodes[DL_ID] = make_node(DL_ID, base + DL_ID, root, range(base, base + 8))
        if not nodes[DL_ID].mem.join(timeout=5.0):
            raise RuntimeError("downloader could not join")
        if not wait_until(lambda: fid in nodes[DL_ID].fn.manifests, 8):
            raise RuntimeError("downloader never got the file list")
        for n in nodes.values():
            n.t.loss_rate = loss
        out = os.path.join(root, "out.bin")
        t0 = time.time()
        ok = nodes[DL_ID].dl.download(fid, out, progress=lambda s: None, timeout=120)
        secs = max(time.time() - t0, 1e-6)
        ok = bool(ok and file_sha(out) == file_sha(src))
        rep = nodes[DL_ID].dl.last_report
        used = len([p for p in rep.get("from", {}) if p != DL_ID])
        return {"seconds": round(secs, 3), "goodput_kBps": round(size / 1024 / secs, 1),
                "sources_used": used, "failovers": rep.get("failovers", 0), "ok": int(ok)}
    finally:
        stop_all(nodes)


def run_sources(trials):
    rows = []
    for loss in (0.0, 0.05):
        for n_src in (1, 2, 3, 4):
            for k in range(trials):
                r = safe(sources_trial, n_src, loss)
                if r:
                    rows.append({"sources": n_src, "loss_pct": int(loss * 100), "trial": k + 1, **r})
                    print(f"sources {n_src}  loss {int(loss * 100)}%  trial {k + 1}: "
                          f"{r['seconds']:.2f} s, used {r['sources_used']} sources, ok={r['ok']}")
    return rows


# ---------------- experiment B: a source crashes during the download ----------------
def crash_trial(crash, loss=0.05):
    base = next_base()
    root = tempfile.mkdtemp()
    nodes = join_all(root, [1, 2, 3, 4], base)
    killed = set()
    try:
        src = os.path.join(root, "src.bin")
        make_file(src, 5_000_000)
        fid = nodes[1].fn.share(src, progress=lambda s: None)["file_id"]
        nodes[DL_ID] = make_node(DL_ID, base + DL_ID, root, range(base, base + 8))
        if not nodes[DL_ID].mem.join(timeout=5.0):
            raise RuntimeError("downloader could not join")
        if not wait_until(lambda: fid in nodes[DL_ID].fn.manifests, 8):
            raise RuntimeError("downloader never got the file list")
        for n in nodes.values():
            n.t.loss_rate = loss
        dl = nodes[DL_ID].dl
        out = os.path.join(root, "out.bin")
        result = {}
        th = threading.Thread(target=lambda: result.update(
            ok=dl.download(fid, out, progress=lambda s: None, timeout=120)))
        t0 = time.time()
        th.start()
        hit = 0
        if crash:
            end = time.time() + 60
            while time.time() < end and th.is_alive():
                job = getattr(dl, "_job", None)
                if job is not None and len(job.done) >= max(1, job.n // 3):
                    break
                time.sleep(0.01)
            if th.is_alive():                       # still downloading: kill peer 2 now
                hit = 1
                victim = nodes[2]
                victim.fn.stop()
                victim.mem.stop()
                victim.t.stop()
                killed.add(2)
        th.join(130)
        secs = time.time() - t0
        ok = bool(result.get("ok") and os.path.exists(out) and file_sha(out) == file_sha(src))
        return {"scenario": "crash" if crash else "baseline", "crash_hit": hit,
                "seconds": round(secs, 3),
                "failovers": dl.last_report.get("failovers", 0), "ok": int(ok)}
    finally:
        stop_all({k: v for k, v in nodes.items() if k not in killed})


def run_crash(trials):
    rows = []
    for k in range(trials):
        for crash in (False, True):
            r = safe(crash_trial, crash)
            if r:
                rows.append({"trial": k + 1, **r})
                print(f"{r['scenario']:>8} trial {k + 1}: {r['seconds']:.2f} s, "
                      f"failovers {r['failovers']}, crash_hit={r['crash_hit']}, ok={r['ok']}")
    return rows


# ---------------- experiment C: time to restore 2 copies after a crash ----------------
def rerep_trial():
    base = next_base()
    root = tempfile.mkdtemp()
    ids = [1, 2, 3, 4]
    nodes = join_all(root, ids, base, rebalance=True)
    killed = set()
    try:
        src = os.path.join(root, "src.bin")
        make_file(src, 1_500_000)
        m = nodes[1].fn.share(src, progress=lambda s: None)
        fid, n = m["file_id"], len(m["chunks"])
        if not wait_until(lambda: all(fid in x.fn.manifests for x in nodes.values()), 8):
            raise RuntimeError("file list did not reach everyone")
        copied = sum(1 for i in range(n) if 2 in S.holders_for(fid, i, ids, 2))
        left = [1, 3, 4]

        def settled():
            return all(sorted(p for p in left if nodes[p].fn.store.has(fid, i))
                       == sorted(S.holders_for(fid, i, left, 2)) for i in range(n))

        t_kill = time.time()
        victim = nodes[2]
        victim.fn.stop()
        victim.mem.stop()
        victim.t.stop()
        killed.add(2)
        detect = restore = ""
        while time.time() - t_kill < 90:
            now = time.time() - t_kill
            if detect == "" and all(2 not in nodes[p].mem.live_ids() for p in left):
                detect = round(now, 2)
            if settled():
                restore = round(now, 2)
                break
            time.sleep(0.1)
        return {"chunks_copied": copied, "detect_s": detect, "restore_s": restore,
                "ok": int(restore != "")}
    finally:
        stop_all({k: v for k, v in nodes.items() if k not in killed})


def run_rerep(trials):
    rows = []
    for k in range(trials):
        r = safe(rerep_trial)
        if r:
            rows.append({"trial": k + 1, **r})
            print(f"re-replication trial {k + 1}: detected after {r['detect_s']} s, "
                  f"restored after {r['restore_s']} s ({r['chunks_copied']} chunks copied)")
    return rows


# ---------------- output ----------------
def write_csv(name, rows):
    if not rows:
        return
    with open(os.path.join(RESULTS, name), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


def tables(sources, crash, rerep):
    text = ""
    if sources:
        text += "\n**Download time vs number of source peers (2.5 MB file)**\n\n"
        text += "| Loss (%) | Sources | Time (s) | Goodput (kB/s) | Sources used | Failovers | Correct |\n"
        text += "|---:|---:|---:|---:|---:|---:|---:|\n"
        for loss in sorted({r["loss_pct"] for r in sources}):
            for n in sorted({r["sources"] for r in sources}):
                rs = [r for r in sources if r["loss_pct"] == loss and r["sources"] == n]
                if rs:
                    text += (f"| {loss} | {n} | {mean(rs, 'seconds'):.2f} | {mean(rs, 'goodput_kBps'):.0f} | "
                             f"{mean(rs, 'sources_used'):.1f} | {mean(rs, 'failovers'):.1f} | "
                             f"{sum(r['ok'] for r in rs)}/{len(rs)} |\n")
    if crash:
        text += "\n**A source peer crashes during a 5 MB download (5% loss)**\n\n"
        text += "| Scenario | Time (s) | Failovers | Crash happened mid-download | Correct |\n"
        text += "|---|---:|---:|---:|---:|\n"
        for sc in ("baseline", "crash"):
            rs = [r for r in crash if r["scenario"] == sc]
            if sc == "crash":
                rs = [r for r in rs if r["crash_hit"]]
            if rs:
                text += (f"| {sc} | {mean(rs, 'seconds'):.2f} | {mean(rs, 'failovers'):.1f} | "
                         f"{len(rs)} of {len([r for r in crash if r['scenario'] == sc])} | "
                         f"{sum(r['ok'] for r in rs)}/{len(rs)} |\n")
    if rerep:
        text += "\n**Restoring 2 copies of every chunk after a peer crashes (4 peers, 1.5 MB file)**\n\n"
        text += "| Trials | Chunks to copy | Crash detected after (s) | All chunks back to 2 copies after (s) |\n"
        text += "|---:|---:|---:|---:|\n"
        good = [r for r in rerep if r["restore_s"] != ""]
        if good:
            text += (f"| {len(good)} | {mean(good, 'chunks_copied'):.0f} | "
                     f"{mean(good, 'detect_s'):.2f} | {mean(good, 'restore_s'):.2f} |\n")
    return text


def make_plots(sources, crash, rerep):
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        print("matplotlib is not installed, so no figures: sudo apt install python3-matplotlib")
        return
    os.makedirs(FIGURES, exist_ok=True)

    if sources:
        plt.figure(figsize=(6, 4))
        for loss in sorted({r["loss_pct"] for r in sources}):
            ns = sorted({r["sources"] for r in sources if r["loss_pct"] == loss})
            ys = [mean([r for r in sources if r["loss_pct"] == loss and r["sources"] == n], "seconds")
                  for n in ns]
            plt.plot(ns, ys, marker="o", label=f"{loss}% packet loss")
        plt.xticks(sorted({r["sources"] for r in sources}))
        plt.xlabel("Peers holding the file (sources)")
        plt.ylabel("Download time (s)")
        plt.title("Download time vs number of sources (2.5 MB)")
        plt.legend()
        plt.grid(True, alpha=0.3)
        plt.tight_layout()
        plt.savefig(os.path.join(FIGURES, "fig_sources_time.png"), dpi=150)
        plt.close()

    if crash:
        base = [r for r in crash if r["scenario"] == "baseline"]
        hit = [r for r in crash if r["scenario"] == "crash" and r["crash_hit"]]
        if base and hit:
            plt.figure(figsize=(5, 4))
            vals = [mean(base, "seconds"), mean(hit, "seconds")]
            plt.bar(["no crash", "source crashes\nmid-download"], vals, color=["#4c78a8", "#e45756"])
            for i, v in enumerate(vals):
                plt.text(i, v, f"{v:.1f} s", ha="center", va="bottom")
            plt.ylabel("Download time (s)")
            plt.title("Download with and without a source crash (5 MB)")
            plt.tight_layout()
            plt.savefig(os.path.join(FIGURES, "fig_crash_download.png"), dpi=150)
            plt.close()

    good = [r for r in rerep if r["restore_s"] != ""]
    if good:
        plt.figure(figsize=(5, 4))
        vals = [mean(good, "detect_s"), mean(good, "restore_s")]
        plt.bar(["crash detected", "2 copies of every\nchunk restored"], vals, color=["#f58518", "#54a24b"])
        for i, v in enumerate(vals):
            plt.text(i, v, f"{v:.1f} s", ha="center", va="bottom")
        plt.ylabel("Seconds after the crash")
        plt.title("Re-replication after a peer crash")
        plt.tight_layout()
        plt.savefig(os.path.join(FIGURES, "fig_rereplication.png"), dpi=150)
        plt.close()
    print("figures written to", FIGURES)


def main():
    trials = 1 if "--quick" in sys.argv else 3
    only = sys.argv[sys.argv.index("--only") + 1] if "--only" in sys.argv else None
    os.makedirs(RESULTS, exist_ok=True)
    sources = run_sources(trials) if only in (None, "sources") else []
    crash = run_crash(trials) if only in (None, "crash") else []
    rerep = run_rerep(trials) if only in (None, "rerep") else []
    write_csv("system_sources.csv", sources)
    write_csv("system_crash.csv", crash)
    write_csv("system_rereplication.csv", rerep)
    text = tables(sources, crash, rerep)
    with open(os.path.join(RESULTS, "system_summary.md"), "w") as f:
        f.write(text)
    print(text)
    make_plots(sources, crash, rerep)


if __name__ == "__main__":
    main()
