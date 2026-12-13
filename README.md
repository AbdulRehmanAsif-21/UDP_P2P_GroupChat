# UDP P2P Group Chat and File Sharing

A serverless peer-to-peer application built on UDP. Peers discover each other without a central server, communicate through group and private chat, and share files distributed across multiple peers. Files are divided into chunks and replicated across the network. Downloads retrieve chunks from multiple peers simultaneously and can survive a peer crashing during a transfer.

**Course Project:** EC-330 Computer Networks  
**Authors:** Abdul Rehman and Tayyab

## Features

- **Reliable delivery over UDP:** Selective Repeat ARQ with a sliding window (32 packets), adaptive retransmission timeout, CRC32 checksum, and SYN sessions. No congestion control.
- **Peer discovery and membership:** LAN broadcast or `--bootstrap`, heartbeats every 1 second, crash detection after 4 seconds, and graceful departure.
- **Group chat:** Per-sender message ordering and duplicate suppression, along with private messaging.
- **Distributed file storage:** Files are divided into 64 KB chunks. Each chunk is stored on 2 peers selected using rendezvous hashing. No single peer needs to store the entire file.
- **Multi-source downloads:** Chunks are downloaded from multiple peers simultaneously, with SHA-256 verification for every chunk and the final file.
- **Automatic failover:** If a peer crashes during a download, the downloader retrieves unavailable chunks from another replica.
- **Self-healing storage:** Lost replicas are recreated after a peer crash. New peers take over their share of chunks, while gracefully departing peers hand over their chunks before leaving.
- **Statistics and experiments:** `--stats` generates CSV statistics, while the `experiments/` directory contains benchmark scripts used to generate performance graphs.

## Requirements

- Linux (tested on Ubuntu).
- Python 3.8 or newer.
- The application itself uses only the Python standard library.
- Matplotlib is required only for generating experiment graphs.

Install Matplotlib if you want to run the graph-generation experiments:

```bash
sudo apt install python3-matplotlib
```

## Quick Start (Four Peers on One Computer)

Open four separate terminals in the project directory.

Start the first peer:

```bash
python3 src/peer.py --id 1
```

Start the second peer:

```bash
python3 src/peer.py --id 2
```

Start the third peer:

```bash
python3 src/peer.py --id 3
```

Start the fourth peer:

```bash
python3 src/peer.py --id 4
```

Each peer must have a unique ID. With the default configuration, IDs from 1 to 10 can be used.

The default UDP port is `5000 + id`, unless a custom port is specified using `--port`.

Once the peers discover each other, you can type messages directly into the terminals. Use `/help` to display the available commands.

### Try File Sharing

Generate the demonstration files:

```bash
bash scripts/make_demo_files.sh
```

This creates a `demo_files/` directory containing three random test files.

In Terminal 1, share the first file:

```text
/share demo_files/demo1.bin
```

Wait until the peer confirms that the file has been shared.

In Terminal 4, list the available files:

```text
/files
```

Download the file:

```text
/download demo1.bin
```

The downloaded file will be saved in:

```text
data/peer4/downloads/
```

Verify that the original and downloaded files are identical:

```bash
sha256sum demo_files/demo1.bin data/peer4/downloads/demo1.bin
```

Both SHA-256 hashes should match.

## Available Commands

| Command | Description |
|---|---|
| `<text>` | Send a message to the entire group. |
| `/msg <id> <text>` | Send a private message to a specific peer. |
| `/peers` | List currently active peers. |
| `/share <path>` | Share a file with the group. |
| `/files` | List all shared files. |
| `/download <name or id> [outfile]` | Download a shared file. |
| `/chunks` | Display the number of chunks of each file stored by this peer. |
| `/stats` | Display transport statistics, including packets, retransmissions, and ACKs. |
| `/loss <0 to 0.99>` | Simulate outgoing packet loss on this peer. |
| `/crash` | Simulate an unexpected crash without sending a goodbye message. |
| `/quit` | Leave gracefully after handing over stored chunks. |
| `/help` | Display available commands. |

## Command-Line Options

| Option | Description | Default |
|---|---|---|
| `--id N` | Unique peer ID (required). | None |
| `--port P` | UDP port used by the peer. | `5000 + id` |
| `--name NAME` | Name displayed in chat. | `peer<id>` |
| `--bootstrap IP:PORT` | Contact a known peer instead of using broadcast discovery. | Broadcast |
| `--port-range A-B` | Port range probed during broadcast discovery. | `5000-5010` |
| `--loss X` | Simulated outgoing packet loss at startup. | `0` |
| `--data-dir DIR` | Directory used for storing chunks and downloads. | `data/peer<id>` |
| `--stats` | Enable CSV statistics output. | Disabled |

## Running on Two or More Computers

Broadcast discovery may not work on some Wi-Fi networks. In such cases, use the `--bootstrap` option to connect peers manually.

### Computer A

Find the computer's local IP address:

```bash
hostname -I
```

Start the first peer:

```bash
python3 src/peer.py --id 1 --port 5001
```

For example, assume Computer A has the IP address `192.168.1.10`.

### Computer B

Connect to Computer A using its IP address and port:

```bash
python3 src/peer.py --id 3 --port 5003 --bootstrap 192.168.1.10:5001
```

Replace the example IP address with the actual address of Computer A.

### Firewall Configuration

If the Ubuntu firewall is enabled, allow the required UDP ports:

```bash
sudo ufw allow 5000:5010/udp
```

Some university Wi-Fi networks block communication between connected devices. If this happens, try using a mobile hotspot.

**WSL2 limitation:** Other computers cannot normally connect directly to peers running inside WSL2 because of its default networking configuration. For demonstrations involving multiple peers, running all peers on one computer is the simplest approach.

## Where the Data Is Stored

Each peer maintains its own data directory.

```text
data/
└── peer<id>/
    ├── chunks/
    │   └── <file_id>/
    │       └── <chunk_number>.bin
    ├── downloads/
    ├── stats.csv
    └── downloads.csv
```

- `chunks/`: Stores file chunks assigned to the peer.
- `downloads/`: Stores completed downloads.
- `stats.csv`: Transport statistics (generated with `--stats`).
- `downloads.csv`: Download statistics (generated with `--stats`).

To reset the application and remove previously stored data:

```bash
rm -rf data/
```

## Running the Tests

Each test can be executed independently.

```bash
python3 tests/test_protocol.py
python3 tests/test_reliable.py
python3 tests/test_storage.py
python3 tests/test_membership.py
python3 tests/test_chat.py
python3 tests/test_filenode.py
python3 tests/test_transfer.py
python3 tests/test_failover.py
python3 tests/test_rebalance.py
python3 tests/test_stats.py
python3 tests/test_peer_cli.py
```

To execute all tests automatically:

```bash
for t in tests/test_*.py; do
    echo "== $t"
    python3 "$t" || break
done
```

The test suite may take approximately 8 minutes to complete, depending on the system.

Each successful test prints a corresponding `All ... tests passed` message.

## Experiments and Performance Graphs

The project includes benchmark scripts for evaluating reliability and system performance.

### Reliability Benchmark

```bash
python3 experiments/bench_reliable.py
```

Evaluates transfer performance under different packet-loss percentages and sliding-window sizes.

### System Benchmark

```bash
python3 experiments/bench_system.py
```

Evaluates multi-source downloads, peer crashes during downloads, and automatic re-replication.

Use `--quick` with the benchmark scripts for shorter test runs:

```bash
python3 experiments/bench_reliable.py --quick
python3 experiments/bench_system.py --quick
```

Results are generated in:

- `report/results/` — CSV files and Markdown result tables.
- `report/figures/` — PNG performance graphs.

## Documentation

| File | Description |
|---|---|
| `docs/protocol_spec.md` | Packet format, message types, reliability, membership, storage, and download mechanisms. |
| `docs/design_decisions.md` | Design choices, implementation decisions, and measured reliability results. |
| `docs/flow_diagrams.md` | Message flow diagrams. |
| `docs/results.md` | Measured results of the system experiments. |
| `docs/interfaces.md` | Module interfaces and communication between components. |
| `docs/demo_script.md` | Step-by-step instructions for the live project demonstration. |

## Project Structure

```text
udp-p2p-chat/
│
├── src/
│   ├── protocol.py
│   ├── reliable.py
│   ├── membership.py
│   ├── chat.py
│   ├── storage.py
│   ├── filenode.py
│   ├── transfer.py
│   ├── stats.py
│   └── peer.py
│
├── tests/
│   └── Automated tests and test helpers
│
├── experiments/
│   └── Benchmark scripts
│
├── scripts/
│   └── make_demo_files.sh
│
├── docs/
│   ├── protocol_spec.md
│   ├── design_decisions.md
│   ├── flow_diagrams.md
│   ├── results.md
│   ├── interfaces.md
│   └── demo_script.md
│
├── report/
│   ├── results/
│   └── figures/
│
├── .gitignore
└── README.md
```

## Troubleshooting

| Problem | Possible Cause and Solution |
|---|---|
| Cannot open UDP port | Another process or peer may already be using the port. Try a different peer ID or specify another port using `--port`. |
| No other peers found yet | Other peers may not have started, or broadcast discovery may be blocked. Wait a few seconds or use `--bootstrap`. |
| Peers discover each other locally but not across computers | Check firewall settings, Wi-Fi isolation, and WSL2 networking limitations. |
| Download reports no working replica | All peers holding a required chunk may be unavailable. Restart the missing peers if possible. |
| File download fails | Check peer connectivity and ensure that the required file replicas are available. |

---

**EC-330 Computer Networks — Semester Project**