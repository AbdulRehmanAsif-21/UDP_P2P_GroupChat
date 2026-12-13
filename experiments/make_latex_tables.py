"""Turns the CSV result files into LaTeX tables, so no number is typed by hand.

    python3 experiments/make_latex_tables.py

Reads  report/results/*.csv   and writes  report/tables/*.tex  (one tabular per file).
A table whose CSV does not exist yet is written as a short note, so the report still compiles.
"""
import csv
import os

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RESULTS = os.path.join(ROOT, "report", "results")
TABLES = os.path.join(ROOT, "report", "tables")


def read(name):
    path = os.path.join(RESULTS, name)
    if not os.path.exists(path):
        return None
    with open(path, newline="") as f:
        rows = list(csv.DictReader(f))
    return rows or None


def num(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def mean(rows, key):
    vals = [num(r[key]) for r in rows if num(r.get(key)) is not None]
    return sum(vals) / len(vals) if vals else 0.0


def count_ok(rows):
    good = sum(1 for r in rows if str(r.get("ok", "1")) in ("1", "True"))
    return f"{good}/{len(rows)}"


def tabular(spec, header, body):
    lines = [r"\begin{tabular}{" + spec + "}", r"\toprule",
             " & ".join(header) + r" \\", r"\midrule"]
    lines += [" & ".join(str(c) for c in row) + r" \\" for row in body]
    lines += [r"\bottomrule", r"\end{tabular}"]
    return "\n".join(lines) + "\n"


def write(name, text):
    os.makedirs(TABLES, exist_ok=True)
    with open(os.path.join(TABLES, name), "w") as f:
        f.write(text)
    print("wrote", os.path.join("report", "tables", name))


def missing(name):
    write(name, r"\textit{(results not generated yet)}" + "\n")


def group(rows, *keys):
    out = {}
    for r in rows:
        out.setdefault(tuple(r[k] for k in keys), []).append(r)
    return out


def sorted_keys(groups):
    return sorted(groups, key=lambda k: tuple(num(x) if num(x) is not None else x for x in k))


def main():
    rel = read("reliability_raw.csv")
    for exp, fname, label, head in (("loss", "loss.tex", "Loss (\\%)", "loss"),
                                    ("window", "window.tex", "Window (packets)", "window")):
        rows = [r for r in rel if r["experiment"] == exp] if rel else []
        if not rows:
            missing(fname)
            continue
        body = []
        g = group(rows, "param")
        for (p,) in sorted_keys(g):
            rs = g[(p,)]
            body.append([p, f"{mean(rs, 'seconds'):.2f}", f"{mean(rs, 'goodput_kBps'):.0f}",
                         f"{mean(rs, 'retransmits'):.0f}", f"{mean(rs, 'packets_sent'):.0f}", count_ok(rs)])
        write(fname, tabular("rrrrrr", [label, "Time (s)", "Goodput (kB/s)", "Retransmissions",
                                         "Packets sent", "Correct"], body))

    src = read("system_sources.csv")
    if src:
        g = group(src, "loss_pct", "sources")
        body = []
        for (loss, n) in sorted_keys(g):
            rs = g[(loss, n)]
            body.append([loss, n, f"{mean(rs, 'seconds'):.2f}", f"{mean(rs, 'goodput_kBps'):.0f}",
                         f"{mean(rs, 'sources_used'):.1f}", f"{mean(rs, 'failovers'):.1f}", count_ok(rs)])
        write("sources.tex", tabular("rrrrrrr", [r"Loss (\%)", "Sources", "Time (s)", "Goodput (kB/s)",
                                                  "Sources used", "Failovers", "Correct"], body))
    else:
        missing("sources.tex")

    crash = read("system_crash.csv")
    if crash:
        body = []
        for sc in ("baseline", "crash"):
            rs = [r for r in crash if r["scenario"] == sc]
            total = len(rs)
            if sc == "crash":
                rs = [r for r in rs if str(r["crash_hit"]) == "1"]
            if rs:
                body.append([sc, f"{mean(rs, 'seconds'):.2f}", f"{mean(rs, 'failovers'):.1f}",
                             f"{len(rs)} of {total}", count_ok(rs)])
        write("crash.tex", tabular("lrrrr", ["Scenario", "Time (s)", "Failovers",
                                              "Crash mid-download", "Correct"], body))
    else:
        missing("crash.tex")

    rer = read("system_rereplication.csv")
    good = [r for r in rer if r["restore_s"] != ""] if rer else []
    if good:
        write("rereplication.tex", tabular("rrrr", ["Trials", "Chunks to copy", "Crash detected (s)",
                                                     "Two copies restored (s)"],
                                           [[len(good), f"{mean(good, 'chunks_copied'):.0f}",
                                             f"{mean(good, 'detect_s'):.2f}", f"{mean(good, 'restore_s'):.2f}"]]))
    else:
        missing("rereplication.tex")

    rep = read("tradeoff_replication.csv")
    if rep:
        g = group(rep, "r")
        body = []
        for (r,) in sorted_keys(g):
            rs = g[(r,)]
            surv = sum(1 for x in rs if str(x["survives_crash"]) == "1")
            body.append([r, f"{mean(rs, 'share_s'):.2f}", f"{mean(rs, 'stored_MB'):.2f}",
                         f"{mean(rs, 'traffic_MB'):.2f}", f"{surv}/{len(rs)}"])
        write("replication.tex", tabular("rrrrr", ["$R$", "Share time (s)", "Data stored (MB)",
                                                    "Traffic while sharing (MB)", "Survives 1 crash"], body))
    else:
        missing("replication.tex")

    chat = read("tradeoff_chat.csv")
    if chat:
        body = []
        for cond in ("idle", "under file transfer"):
            rs = [r for r in chat if r["condition"] == cond]
            if rs:
                body.append([cond, f"{mean(rs, 'median_ms'):.1f}", f"{mean(rs, 'p95_ms'):.1f}",
                             f"{mean(rs, 'max_ms'):.1f}",
                             f"{int(sum(num(r['delivered']) for r in rs))}/{int(sum(num(r['expected']) for r in rs))}",
                             f"{mean(rs, 'file_MBps'):.2f}"])
        write("chat.tex", tabular("lrrrrr", ["Condition", "Median (ms)", "95th pct (ms)", "Max (ms)",
                                              "Delivered", "File (MB/s)"], body))
    else:
        missing("chat.tex")


if __name__ == "__main__":
    main()
