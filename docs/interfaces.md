# Module Interfaces

## Contract Between Abdul Rehman and Tayyab

This document defines the interfaces between the project's modules. Both developers must follow these function names, parameters, and callback formats to ensure compatibility.

## 1. reliable.py (Abdul Rehman)

```python
class ReliableTransport:
    def __init__(self, my_id, port, on_message, on_blob, on_unreachable, loss_rate=0.0)

    def start(self)
    def stop(self)

    def send(self, addr, msg_type, payload=b"", stream=0, reliable=True)

    def send_blob(self, addr, msg_type, data, stream)

    def alloc_stream(self) -> int

    stats: dict
```

Callbacks:

- `on_message(msg, addr)`: called for each in-order small message.
- `on_blob(msg_type, sender_id, stream, data, addr)`: called when a blob is fully received.
- `on_unreachable(addr)`: called after 8 failed retries.

Blob packets must be split into 1024-byte chunks, with FIN on the last packet.

Statistics must include sent packets, retransmissions, ACKs, and bytes.

## 2. membership.py (Tayyab)

```python
class Membership:
    def __init__(self, my_id, port, name, transport, on_peer_joined, on_peer_dead)

    def name_of(self, peer_id) -> str
    def peer_unreachable(self, addr)
    def stop(self)

    def join(self, bootstrap=None)
    def handle(self, msg, addr)
    def leave(self)

    def live_ids(self) -> list[int]
    def addr_of(self, peer_id) -> (ip, port)
```

Responsibilities:

- JOIN
- JOIN_ACK
- HEARTBEAT
- LEAVE
- Dead-peer detection

## 3. storage.py (Abdul Rehman)

```python
def make_manifest(path) -> dict

def holders_for(file_id, chunk, live_ids, r=2) -> list

class ChunkStore:
    def put(self, file_id, chunk, data)
    def get(self, file_id, chunk) -> bytes | None
    def has(self, file_id, chunk) -> bool
    def delete(self, file_id, chunk)
```

Manifest format:

- file_id
- name
- size
- chunk_size
- sha
- chunks containing index and SHA hash

Use rendezvous hashing to determine the top replica holders.

## 4. filenode.py (Abdul Rehman)

FileNode lives in `filenode.py` (moved out of `storage.py`).

```python
class FileNode:
    def __init__(self, my_id, transport, membership, store, r=2)
    def share(self, path, progress=print) -> manifest      # blocking
    def handle(self, msg, addr)          # STORE_CHUNK, CHUNK_STORED, CHUNK_REQUEST, CHUNK_ERROR, LOCATION_UPDATE
    def on_blob(self, msg_type, sender, stream, data, addr) -> bool   # True if FileNode used it, False = not mine (give to Downloader)
    def on_peer_joined(self, peer_id)    # sends FILE_LIST to the newcomer
    def live_holders(self, file_id, chunk) -> list[int]    # holders that are alive (may include my own id)
    def files(self) -> list[dict]        # [{"file_id","name","size","chunks"}]
    def find(self, name_or_id) -> file_id or None

    # rebalancing (PR10)
    def start(self); def stop(self)          # start/stop the background rebalance thread
    def request_rebalance(self)
    def on_peer_dead(self, peer_id)          # called by peer.py
    def hand_off(self, progress=print)       # blocking, call before membership.leave()

    manifests: dict   # file_id -> manifest
    holders: dict     # (file_id, chunk) -> [peer ids]
    on_chunk_error = None   # set by Downloader: callback(file_id, chunk, sender_id)
```

## 5. transfer.py (Tayyab)

```python
class Downloader:
    def __init__(self, my_id, transport, membership, filenode)

    def download(self, file_id, out_path) -> bool

    def on_blob(self, msg_type, sender_id, stream, data, addr)

    def on_peer_dead(self, peer_id)

    last_report: dict   # {"file","ok","seconds","bytes","from":{peer_id:chunks},"failovers"}  (used for graphs)
```

Responsibilities:

- Multi-source parallel downloads.
- Chunk hash verification.
- Failover.
- Re-requesting chunks from alternative replicas.

## 6. chat.py (Tayyab)

```python
class Chat:
    def __init__(self, my_id, transport, membership)

    def send_group(self, text)
    def send_private(self, to_id, text)

    def handle(self, msg, addr)
```

Responsibilities:

- Group messaging.
- Private messaging.
- Display messages in `[name] text` format.