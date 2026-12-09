# Flow Diagrams

Message names are the ones in `docs/protocol_spec.md`. Stream numbers in the examples are arbitrary.

## Figure 1. Architecture

Every peer runs the same modules. Everything goes through the reliable layer, which sits on a UDP socket.

```mermaid
flowchart TB
    CLI["peer.py (command line)"]
    CLI --> CHAT["chat.py (group and private chat)"]
    CLI --> FN["filenode.py (share, serve chunks, rebalance)"]
    CLI --> DL["transfer.py (download and failover)"]
    CLI --> MEM["membership.py (join, heartbeat, crash detection)"]
    CHAT --> REL["reliable.py (selective repeat over UDP)"]
    FN --> REL
    DL --> REL
    MEM --> REL
    DL --> FN
    FN --> ST["storage.py (chunks, hashing, placement)"]
    REL --> PR["protocol.py (header and CRC32)"]
    REL --> UDP[("UDP socket")]
```

## Figure 2. A peer joins the group

A new peer finds the others without a server. Here it knows one peer (`--bootstrap`). With LAN broadcast its JOIN reaches everyone at once.

```mermaid
sequenceDiagram
    participant D as New peer D
    participant A as Peer A (lowest id)
    participant B as Peer B
    D->>A: JOIN (unreliable, repeated every second until answered, random session id)
    A-->>D: JOIN_ACK (unreliable, member list A and B)
    Note over D: D now knows B from A's list
    D->>B: JOIN (D introduces itself)
    B-->>D: JOIN_ACK (member list)
    A->>D: FILE_LIST (blob with all file manifests and the chunk table)
    loop every 1 s
        A->>D: HEARTBEAT
        D->>A: HEARTBEAT
        B->>D: HEARTBEAT
    end
```

## Figure 3. Group chat when a packet is lost

The reliable layer keeps each sender's messages in order and free of duplicates, even when packets are lost.

```mermaid
sequenceDiagram
    participant A as Sender A
    participant B as Receiver B
    A-xB: CHAT seq=7 (lost)
    A->>B: CHAT seq=8
    B-->>A: ACK 8
    Note over B: 8 is buffered because 7 is missing
    Note over A: timer for 7 expires (RTO)
    A->>B: CHAT seq=7 (retransmission)
    B-->>A: ACK 7
    Note over B: delivers 7 and then 8 in the right order
```

## Figure 4. Reliable transfer with selective repeat

Each packet is acknowledged on its own, so only the lost packet is sent again. This is how a 64 KB chunk (64 packets) travels. Four packets are shown.

```mermaid
sequenceDiagram
    participant S as Sender
    participant R as Receiver
    S->>R: seq=100 (SYN, first packet of the stream)
    S-xR: seq=101 (lost)
    S->>R: seq=102
    S->>R: seq=103 (FIN, last packet)
    R-->>S: ACK 100
    R-->>S: ACK 102
    R-->>S: ACK 103
    Note over R: delivers 100 and buffers 102 and 103
    Note over S: timer for 101 expires and the timeout doubles
    S->>R: seq=101 (retransmission)
    R-->>S: ACK 101
    Note over R: delivers 101 102 103 in order and FIN completes the blob
```

## Figure 5. Sharing a file

The seeder splits the file, pushes every chunk to its two holders, and announces the file when all copies are confirmed.

```mermaid
sequenceDiagram
    participant S as Seeder S
    participant P1 as Holder P1
    participant P2 as Holder P2
    participant O as Other peers
    Note over S: split into 64 KB chunks and compute SHA-256 of every chunk and of the file
    Note over S: rendezvous hashing picks the 2 holders of each chunk (chunk 7 goes to P1 and P2)
    par to P1
        S->>P1: STORE_CHUNK (chunk 7, stream 12, sha)
        S->>P1: CHUNK_DATA blob (64 packets, FIN on the last)
        Note over P1: checks the SHA-256 and stores the chunk
        P1-->>S: CHUNK_STORED (chunk 7)
    and to P2
        S->>P2: STORE_CHUNK (chunk 7, stream 31, sha)
        S->>P2: CHUNK_DATA blob
        P2-->>S: CHUNK_STORED (chunk 7)
    end
    Note over S: repeated for every chunk, 4 chunks in flight at a time
    S->>O: FILE_ANNOUNCE blob (manifest and chunk table)
    Note over S: keeps only the chunks it is assigned, so nobody stores the whole file
```

## Figure 6. Download from several sources when one source crashes

The downloader asks different holders for different chunks in parallel, checks every chunk, and switches to the other replica when a source fails.

```mermaid
sequenceDiagram
    participant D as Downloader D
    participant P1 as Holder P1
    participant P2 as Holder P2
    D->>P1: CHUNK_REQUEST (chunk 3, stream 20)
    D->>P2: CHUNK_REQUEST (chunk 4, stream 21)
    P1-->>D: CHUNK_DATA blob (chunk 3)
    Note over D: SHA-256 matches and chunk 3 is written to the .part file
    Note over P2: crashes before answering
    Note over D: the request for chunk 4 times out after 4 s or P2 is declared dead when its heartbeats stop
    D->>P1: CHUNK_REQUEST (chunk 4, other replica, stream 22)
    P1-->>D: CHUNK_DATA blob (chunk 4)
    Note over D: all chunks verified, whole-file SHA-256 checked, .part renamed to the final file
```

## Figure 7. A peer crashes and its chunks are copied again (re-replication)

```mermaid
sequenceDiagram
    participant P2 as Peer P2 (crashes)
    participant P1 as Peer P1
    participant P3 as Peer P3
    participant P4 as Peer P4
    Note over P2: crashes (chunk 5 was stored on P2 and P3)
    Note over P1,P4: no HEARTBEAT from P2 for 4 s so P1, P3 and P4 each mark P2 dead
    Note over P1,P4: wait 1.5 s for membership to settle and compare holders with the rendezvous ranking
    Note over P3: P3 is the lowest id live holder of chunk 5 so P3 sends it and P4 is the new second holder
    P3->>P4: STORE_CHUNK (chunk 5)
    P3->>P4: CHUNK_DATA blob
    P4-->>P3: CHUNK_STORED
    P3->>P1: LOCATION_UPDATE (chunk 5, add P4)
    P3->>P4: LOCATION_UPDATE (chunk 5, add P4)
    Note over P1,P4: every chunk table lists two live holders for chunk 5 again
```

## Figure 8. A new peer takes over chunks (join takeover)

```mermaid
sequenceDiagram
    participant N as New peer N
    participant H1 as Old holder H1 (lowest id)
    participant H2 as Old holder H2
    Note over N,H1: N joins as in Figure 2
    Note over H1,H2: after 1.5 s each peer finds the chunks where N now ranks in the top 2
    H1->>N: STORE_CHUNK and CHUNK_DATA blob
    N-->>H1: CHUNK_STORED
    H1->>H2: LOCATION_UPDATE (add N)
    H1->>N: LOCATION_UPDATE (add N)
    Note over H2: N has confirmed so H2 is no longer needed for this chunk and deletes its copy
    H2->>H1: LOCATION_UPDATE (remove H2)
    H2->>N: LOCATION_UPDATE (remove H2)
```

## Figure 9. A peer leaves gracefully (hand-off)

```mermaid
sequenceDiagram
    participant Q as Leaving peer Q
    participant P as Remaining peers
    Note over Q: the user types /quit
    Q->>P: STORE_CHUNK and CHUNK_DATA (every chunk that would drop below 2 copies)
    P-->>Q: CHUNK_STORED
    Q->>P: LOCATION_UPDATE (add the new holders, remove Q)
    Q->>P: LEAVE
    Note over P: Q is removed at once, with no heartbeat timeout and no gap in replication
```
