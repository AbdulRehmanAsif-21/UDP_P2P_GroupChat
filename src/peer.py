"""One peer of the UDP P2P group chat and file-sharing system."""
import argparse
import os
import shlex
import sys
import threading
from types import SimpleNamespace
from stats import StatsLogger

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import protocol as P
import storage as S
from reliable import ReliableTransport
from membership import Membership
from chat import Chat
from filenode import FileNode
from transfer import Downloader

MEMBERSHIP_TYPES = (P.JOIN, P.JOIN_ACK, P.LEAVE, P.HEARTBEAT)
CHAT_TYPES = (P.CHAT, P.CHAT_PRIVATE)
FILE_TYPES = (P.STORE_CHUNK, P.CHUNK_STORED, P.CHUNK_REQUEST,
              P.CHUNK_ERROR, P.LOCATION_UPDATE)

HELP = """commands:
  <text>                    send to the whole group
  /msg <id> <text>          private message
  /peers                    list live peers
  /share <path>             share a file with the group
  /files                    list shared files
  /download <name|id> [out] download a shared file
  /chunks                   how many chunks this peer stores
  /stats                    transport statistics
  /loss <0-1>               simulate outgoing packet loss
  /crash                    simulate a crash (no goodbye)
  /quit                     leave the group"""


def out(text):
    print(text, flush=True)


def parse_range(text):
    lo, _, hi = text.partition("-")
    return range(int(lo), int(hi or lo) + 1)


def parse_addr(text):
    ip, sep, port = text.rpartition(":")
    if not sep or not ip:
        raise ValueError("expected ip:port")
    return (ip, int(port))


def parse_args():
    ap = argparse.ArgumentParser(description="UDP P2P group chat and file sharing peer")
    ap.add_argument("--id", type=int, required=True, help="unique peer id (1-65535)")
    ap.add_argument("--port", type=int, help="UDP port (default 5000 + id)")
    ap.add_argument("--name", help="display name (default peer<id>)")
    ap.add_argument("--bootstrap", help="ip:port of a running peer (skips LAN broadcast)")
    ap.add_argument("--port-range", default="5000-5010",
                    help="ports probed by broadcast discovery (same on all peers)")
    ap.add_argument("--loss", type=float, default=0.0, help="simulated packet loss 0-1")
    ap.add_argument("--data-dir", help="where chunks and downloads are kept (default data/peer<id>)")
    ap.add_argument("--stats", action="store_true",
                    help="write <data-dir>/stats.csv and downloads.csv")
    args = ap.parse_args()
    if not 1 <= args.id <= 65535:
        ap.error("--id must be 1-65535")
    if not 0.0 <= args.loss < 1.0:
        ap.error("--loss must be in [0, 1)")
    try:
        args.port_range = parse_range(args.port_range)
    except ValueError:
        ap.error("--port-range must look like 5000-5010")
    args.port = args.port or 5000 + args.id
    if not 1 <= args.port <= 65535:
        ap.error("--port must be 1-65535")
    args.name = args.name or f"peer{args.id}"
    args.data_dir = args.data_dir or os.path.join("data", f"peer{args.id}")
    args.bootstrap_addr = None
    if args.bootstrap:
        try:
            args.bootstrap_addr = parse_addr(args.bootstrap)
        except ValueError:
            ap.error("--bootstrap must look like 192.168.1.5:5001")
    return args


def build(args):
    app = SimpleNamespace(args=args, names={})

    def on_message(msg, addr):
        if msg.msg_type in MEMBERSHIP_TYPES:
            app.mem.handle(msg, addr)
        elif msg.msg_type in CHAT_TYPES:
            app.chat.handle(msg, addr)
        elif msg.msg_type in FILE_TYPES:
            app.fn.handle(msg, addr)

    def on_blob(msg_type, sender, stream, data, addr):
        # the downloader only claims blobs that answer its own requests
        if not app.dl.on_blob(msg_type, sender, stream, data, addr):
            app.fn.on_blob(msg_type, sender, stream, data, addr)

    def peer_joined(pid):
        app.names[pid] = app.mem.name_of(pid)
        out(f"+ {app.names[pid]} (id {pid}) joined")
        app.fn.on_peer_joined(pid)

    def peer_dead(pid):
        name = app.names.get(pid, f"peer{pid}")
        out(f"- {name} (id {pid}) left or crashed")
        app.dl.on_peer_dead(pid)
        if hasattr(app.fn, "on_peer_dead"):        # re-replication hook (PR10)
            app.fn.on_peer_dead(pid)

    app.t = ReliableTransport(args.id, args.port, on_message, on_blob,
                              lambda addr: app.mem.peer_unreachable(addr),
                              loss_rate=args.loss)
    app.mem = Membership(args.id, args.port, args.name, app.t, peer_joined, peer_dead,
                         port_range=args.port_range)
    app.chat = Chat(args.id, app.t, app.mem, on_display=out)
    app.store = S.ChunkStore(os.path.join(args.data_dir, "chunks"))
    app.fn = FileNode(args.id, app.t, app.mem, app.store)
    app.dl = Downloader(args.id, app.t, app.mem, app.fn)
    return app


# ---------------- commands ----------------
def background(fn):
    threading.Thread(target=fn, daemon=True).start()


def cmd_peers(app):
    for pid in app.mem.live_ids():
        if pid == app.args.id:
            out(f"  {pid}: {app.args.name} (me)")
            continue
        try:
            ip, port = app.mem.addr_of(pid)
            out(f"  {pid}: {app.mem.name_of(pid)}  {ip}:{port}")
        except KeyError:
            pass


def cmd_files(app):
    files = app.fn.files()
    if not files:
        out("no shared files yet")
    for f in files:
        out(f"  {f['name']}  id={f['file_id']}  {f['size']} bytes  {f['chunks']} chunks")


def cmd_chunks(app):
    files = app.fn.files()
    if not files:
        out("no shared files yet")
    for f in files:
        have = app.store.chunks_of(f["file_id"])
        out(f"  {f['name']}: this peer stores {len(have)}/{f['chunks']} chunks")


def cmd_share(app, rest):
    path = os.path.expanduser(rest.strip().strip("'\""))
    if not os.path.isfile(path):
        out(f"no such file: {path}")
        return

    def work():
        try:
            app.fn.share(path, progress=out)
        except Exception as e:
            out(f"share failed: {e}")
    background(work)


def cmd_download(app, rest):
    try:
        parts = shlex.split(rest)
    except ValueError:
        parts = []
    if not parts:
        out("usage: /download <name|id> [outfile]")
        return
    fid = app.fn.find(parts[0])
    if fid is None:
        out("unknown file - use /files to see what is shared")
        return
    name = app.fn.manifests[fid]["name"]
    dest = parts[1] if len(parts) > 1 else os.path.join(app.args.data_dir, "downloads", name)
    os.makedirs(os.path.dirname(os.path.abspath(dest)), exist_ok=True)

    def work():
        ok = app.dl.download(fid, dest, progress=out)
        if getattr(app, "stats", None):
            app.stats.log_download(app.dl.last_report)
        out(f"saved to {dest}" if ok else "download FAILED")
    background(work)


def cmd_msg(app, rest):
    parts = rest.split(None, 1)
    if len(parts) < 2 or not parts[0].isdigit():
        out("usage: /msg <id> <text>")
        return
    if not app.chat.send_private(int(parts[0]), parts[1]):
        out(f"no such peer: {parts[0]}")


def cmd_loss(app, rest):
    try:
        value = float(rest)
        if not 0.0 <= value < 1.0:
            raise ValueError
    except ValueError:
        out("usage: /loss <0 to 0.99>")
        return
    app.t.loss_rate = value
    out(f"simulated loss set to {value:.0%}")


def repl(app):
    interactive = sys.stdin.isatty()
    while True:
        try:
            line = input("> " if interactive else "").strip()
        except (EOFError, KeyboardInterrupt):
            return
        if not line:
            continue
        if not line.startswith("/"):
            app.chat.send_group(line)
            continue
        cmd, _, rest = line.partition(" ")
        cmd, rest = cmd.lower(), rest.strip()
        if cmd in ("/quit", "/exit"):
            return
        elif cmd == "/crash":
            out("simulating a crash (no LEAVE sent)")
            os._exit(1)
        elif cmd == "/help":
            out(HELP)
        elif cmd == "/peers":
            cmd_peers(app)
        elif cmd == "/files":
            cmd_files(app)
        elif cmd == "/chunks":
            cmd_chunks(app)
        elif cmd == "/stats":
            out("  " + ", ".join(f"{k}={v}" for k, v in app.t.stats.items()))
        elif cmd == "/share":
            cmd_share(app, rest)
        elif cmd == "/download":
            cmd_download(app, rest)
        elif cmd == "/msg":
            cmd_msg(app, rest)
        elif cmd == "/loss":
            cmd_loss(app, rest)
        else:
            out("unknown command - type /help")


def shutdown(app):
    if getattr(app, "stats", None):
        app.stats.stop()
    out("leaving the group...")
    if hasattr(app.fn, "hand_off"):                 # hand chunks over first (PR10)
        try:
            app.fn.hand_off(progress=out)
        except Exception as e:
            out(f"hand-off failed: {e}")
    app.mem.leave()
    app.t.stop()


def main():
    args = parse_args()
    try:
        app = build(args)
    except OSError as e:
        print(f"cannot open UDP port {args.port}: {e}")
        sys.exit(1)
    app.t.start()
    app.fn.start()
    app.stats = None
    if args.stats:
        app.stats = StatsLogger(args.data_dir, app.t, app.mem, app.store)
        app.stats.start()
    out(f"peer '{args.name}' (id {args.id}) on UDP port {args.port}, data in {args.data_dir}")
    if not args.bootstrap_addr and args.port not in args.port_range:
        out("warning: this port is outside --port-range, so other peers cannot find you by broadcast")
    if app.mem.join(bootstrap=args.bootstrap_addr, timeout=3.0):
        out(f"joined the group ({len(app.mem.live_ids())} peers)")
    else:
        out("no other peers found yet - waiting for others to join")
    out("type /help for commands")
    try:
        repl(app)
    finally:
        shutdown(app)


if __name__ == "__main__":
    main()
