# UDP P2P GroupChat Protocol Specification

## 1. Overview

The application uses UDP for peer-to-peer communication. A custom protocol provides message identification, reliable delivery, acknowledgements, peer discovery, and file chunk transfer.

## 2. Packet Format

Each packet consists of a fixed-size header followed by a variable-length payload.

| Field | Size (bytes) | Description |
|---|---:|---|
| Magic | 2 | Protocol identifier (`PG`) |
| Version | 1 | Protocol version |
| Message Type | 1 | Identifies the message |
| Flags | 1 | RELIABLE, FIN, SYN |
| Stream | 1 | Identifies a logical stream |
| Sender ID | 4 | Unique peer identifier |
| Sequence | 4 | Packet sequence number |
| Payload Length | 2 | Payload size |
| Payload | Variable | Maximum 1024 bytes |

All multi-byte header fields use network byte order (big-endian).

## 3. Message Types

| Value | Message | Blob | Payload |
|---|---|---|---|
| 0x01 | JOIN | No | Peer joins the network |
| 0x02 | JOIN_ACK | No | Join acknowledgement |
| 0x03 | HEARTBEAT | No | Peer liveness check |
| 0x04 | LEAVE | No | Peer leaves the network |
| 0x10 | CHAT | No | Group chat message |
| 0x11 | CHAT_PRIVATE | No | Private chat message |
| 0x20 | FILE_ANNOUNCE | Yes | Announce a shared file |
| 0x21 | FILE_LIST | Yes | Request or provide file listings |
| 0x22 | STORE_CHUNK | No | Store a file chunk |
| 0x23 | CHUNK_STORED | No | Confirm chunk storage |
| 0x24 | CHUNK_REQUEST | No | Request a file chunk |
| 0x25 | CHUNK_DATA | Yes | Transfer file chunk data |
| 0x26 | CHUNK_ERROR | No | Report a chunk error |
| 0x27 | LOCATION_UPDATE | No | Chunk table update: {"file_id", "ops":[{"c": chunk, "a":[peer ids that now hold it], "r":[peer ids that no longer hold it]}]}, at most 12 ops per packet |
| 0xFE | ACK | No | Acknowledge reliable packet |

Blob = a message larger than 1024 bytes, sent as consecutive packets on one stream, FIN flag on the last. FILE_ANNOUNCE, FILE_LIST and CHUNK_DATA are blobs. A CHUNK_DATA blob carries no header info: the receiver knows which chunk it is from the earlier STORE_CHUNK / CHUNK_REQUEST that named the stream id. The reply to CHUNK_REQUEST is sent on the stream id given in the request.

## 4. Flags

| Flag | Value | Description |
|---|---:|---|
| RELIABLE | 0x01 | Packet requires acknowledgement |
| FIN | 0x02 | Last packet of a transfer |
| SYN | 0x04 | First packet of a new sender session |

Flags can be combined using bitwise OR.

## 5. Reliability

Reliable messages use a selective-repeat sliding-window protocol.

- Sender window size: 32 packets.
- Receiver window size: 64 packets.
- Initial retransmission timeout: 300 ms.
- Minimum retransmission timeout: 100 ms.
- Maximum retransmission timeout: 1000 ms.
- Maximum retransmissions: 8.
- Sequence numbers are 32-bit unsigned integers.
- Sequence numbers start at a random value and wrap at 2^32.
- ACK packets acknowledge individual sequence numbers.
- Out-of-order packets are buffered until missing packets arrive.
- Duplicate packets are acknowledged but not delivered again.
- RTT measurements dynamically adjust the retransmission timeout.

### Session Initialization

The first reliable packet sent to a peer on a stream carries the SYN flag.

A receiver without a matching session ignores non-SYN packets without acknowledging them.

A SYN packet with a sequence number outside the current receive window starts a fresh session.

The receiver accepts sequence numbers in the range:

`[expected, expected + 64)`

- JOIN carries a random "session" number chosen at startup. A JOIN from a known peer with the same session is a duplicate (ignored); a different session means the peer restarted, so its old state is discarded.

## 6. Membership Discovery

- JOIN is sent to `255.255.255.255` and `127.0.0.1` on every port of the agreed port range (default 5000-5010), or directly to `--bootstrap ip:port`.
- JOIN is retried every second for up to 5 seconds.
- Peer IDs must be unique.
- HEARTBEAT messages are sent periodically to known peers.
- A peer is considered dead after 4 seconds without a heartbeat.
- LEAVE messages notify other peers when a peer exits gracefully.

## 7. File Storage

### File Identification and Manifests

- Each shared file is identified using its SHA-256 hash.
- `file_id` = first 16 hex characters of the file's SHA-256 (so identical files get identical IDs on every peer).
- Each file manifest contains:
  - `file_id`: Unique file identifier.
  - `name`: Original filename.
  - `size`: Total file size in bytes.
  - `chunk_size`: Maximum storage chunk size.
  - `sha`: Full SHA-256 hash of the file.
  - `chunks`: List of chunk indexes and their individual SHA-256 hashes.
- FILE_ANNOUNCE distributes the file manifest to other peers.

### Chunking and Verification

- Files are divided into storage chunks of at most 64 KiB.
- Each chunk has a sequential zero-based index.
- Each chunk is identified by its SHA-256 hash.
- Received chunks are verified against their manifest hashes before being accepted.
- The complete file is verified against its full SHA-256 hash after reassembly.
- File transfer packets carry at most 1024 bytes of payload. Large storage chunks are therefore transferred through multiple reliable packets.

### Chunk Placement

- Chunks are distributed across live peers using rendezvous hashing.
- Every peer independently calculates the same chunk placement using peer IDs, file IDs, and chunk indexes.
- The two highest-ranked peers are selected as the default holders of each chunk (`r = 2`).
- A peer stores only its assigned chunks rather than the entire file.
- When a new peer joins or an existing peer leaves, rendezvous hashing recalculates chunk placement.
- Only chunks whose assigned holders change need to be redistributed.

### Local Chunk Storage

- Chunks are stored locally using the following directory structure:

  `storage/<file_id>/<chunk_index>.bin`

- Chunk writes use temporary files followed by atomic replacement to prevent partially written chunks.
- Peers can check chunk availability, retrieve stored chunks, delete chunks, and calculate total local storage usage.

### Rebalancing (re-replication, join takeover, hand-off)

- 1.5 s after any membership change (join, leave, crash) or LOCATION_UPDATE, every peer compares, for each chunk, the live holders in its table with the desired holders (rendezvous ranking over live peers).
- Missing holders: the lowest-ID live holder that has the chunk sends it (STORE_CHUNK + CHUNK_DATA) and, after CHUNK_STORED, broadcasts LOCATION_UPDATE with "a" = new holders.
- Surplus holders: a peer that holds a chunk it is no longer ranked for deletes it only when every desired holder is already in its table, then broadcasts "r" = [itself].
- Hand-off: on /quit a peer first pushes each chunk it holds to the peers that will need it once it is gone, broadcasts the updates, and only then sends LEAVE (same stream, so the order is kept).
- A peer that receives a LOCATION_UPDATE for a file it does not know yet keeps the ops and applies them when the manifest arrives.

## 8. Download

1. Chunks already in the local store are used first (verified by hash).
2. For every other chunk, pick the live holder with the fewest requests in flight (at most 2 per holder) and send CHUNK_REQUEST with a free stream id. Different chunks go to different holders in parallel.
3. The holder answers with a CHUNK_DATA blob on that stream, or CHUNK_ERROR.
4. Every chunk is checked against its SHA-256 from the manifest. A bad copy is discarded and the chunk is requested from another holder.
5. Chunks are written at their offset in <name>.part. When all are done, the whole-file SHA-256 is checked and the file is renamed.
Failover: a request with no reply after 4 s, a CHUNK_ERROR, or the holder being declared dead makes the downloader re-request that chunk from another live holder. If a chunk has no live remote holder for 3 s, or every holder has failed it 3 times, the download fails and the partial file is deleted.

## 9. Unreachable Peers

If a reliable packet receives no acknowledgement after eight retransmissions, the peer is reported as unreachable through the `on_unreachable(addr)` callback.

## 10. Protocol Validation

The receiver validates:

- Packet magic.
- Protocol version.
- Header size.
- Payload length.
- Total packet length.

Invalid packets are rejected.

## 11. Peer program and commands

Run: `python3 src/peer.py --id N [--port P] [--name NAME] [--bootstrap IP:PORT] [--port-range A-B] [--loss X] [--data-dir DIR]`

[--stats]
`--stats` writes `<data-dir>/stats.csv` (one row per second: time, live peers, stored bytes, transport counters) and `<data-dir>/downloads.csv` (one row per finished download).

Commands: plain text = group chat; /msg ID TEXT; /peers; /share PATH; /files; /download NAME|ID [OUTFILE]; /chunks; /stats; /loss X; /crash (simulated crash, no LEAVE sent); /quit (graceful leave).