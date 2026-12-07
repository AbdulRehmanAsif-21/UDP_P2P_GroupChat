# Design Decisions and Measured Results

## 1. Project Overview

This document records the major design decisions and experimental results for the UDP Peer-to-Peer Group Chat application.

The project implements peer-to-peer communication over UDP, with reliable message delivery, peer membership management, and file-sharing functionality.

The objective of this report is to explain the key implementation decisions and evaluate the reliability layer under different packet-loss rates and transmission window sizes.

## 2. Transport Protocol

### Decision

UDP is used as the underlying transport protocol.

### Rationale

UDP provides a lightweight communication mechanism without establishing a connection before transmitting data. This gives the application greater control over packet handling, reliability, and peer-to-peer communication.

However, UDP does not inherently guarantee delivery, ordering, or retransmission. These responsibilities are handled by the application's reliability layer.

## 3. Reliable Data Transmission

### Decision

A custom reliability layer is implemented on top of UDP.

### Rationale

The reliability layer handles packet acknowledgements, retransmissions, timeout management, and tracking of outstanding packets.

This allows the application to provide more reliable communication while retaining UDP as its underlying transport protocol.

The implementation uses the following configuration:

| Parameter | Value |
|---|---:|
| Initial retransmission timeout (RTO) | 0.3 seconds |
| Minimum RTO | 0.1 seconds |
| Maximum RTO | 1.0 second |
| Maximum retransmissions | 8 |
| Transmission window | 32 packets |
| Receive window | 64 packets |

The retransmission limit prevents packets from being retransmitted indefinitely. When the retry limit is exhausted, the peer is treated as unreachable.

## 4. Transmission Window

### Decision

A sliding transmission window is used to control the number of outstanding reliable packets.

### Rationale

Sending packets individually and waiting for each acknowledgement would introduce unnecessary delays.

A transmission window allows multiple packets to remain in flight simultaneously. This improves throughput by reducing the impact of waiting for individual acknowledgements.

The benchmark evaluates window sizes of 1, 2, 4, 8, 16, and 32 packets.

## 5. Message and Stream Handling

### Decision

The application uses its own protocol and stream identifiers to distinguish communication flows.

### Rationale

Separating message handling from the underlying UDP transport allows different application messages and reliable data transfers to be processed through a common communication mechanism.

Stream identifiers are allocated within the supported range, allowing multiple reliable communication streams to be distinguished.

The protocol implementation is maintained separately from the reliability and application-level components.

## 6. Peer Membership

### Decision

Peer membership is managed separately from reliable data transmission.

### Rationale

Separating membership management from the transport layer keeps peer discovery and membership operations independent of message delivery.

This allows the application to manage peer participation and detect peers that become unreachable without combining these responsibilities with the protocol implementation.

## 7. File Sharing and Storage

### Decision

File sharing is implemented using chunk-based transfer and distributed storage.

### Rationale

Large files are divided into smaller chunks instead of being transmitted as a single large message.

This approach allows individual chunks to be transferred and managed separately.

File identification uses a SHA-256-based identifier. The storage implementation also supports replication so that file chunks can be held by multiple peers.

## 8. Reliability and Performance Trade-offs

The reliability and performance of UDP communication depend on several factors:

- **Packet loss:** Lost data packets and acknowledgements can trigger retransmissions.
- **Retransmission timeout:** A short timeout can cause unnecessary retransmissions, while a long timeout increases recovery time.
- **Transmission window:** A larger window can improve throughput by allowing more packets to remain in flight.
- **Retry limit:** A finite retry limit prevents indefinite retransmission but can cause a transfer to fail when packet loss is sufficiently high.

The benchmark results in the following section demonstrate these trade-offs experimentally.

## 9. Measured Results

### Machine

Machine: Laptop model not reported, Intel(R) Core(TM) i7-10610U CPU @ 1.80GHz, 8 logical CPUs, 8 GB RAM.

### Experimental Setup

The reliability benchmark was executed using UDP communication over localhost.

The benchmark evaluated:

1. Different packet-loss rates while transferring a 512 KB payload.
2. Different transmission window sizes while transferring a 128 KB payload at 10% packet loss.

Each configuration was executed three times during the full benchmark.

The reported values represent the benchmark summary across the three trials.

### 9.1 Packet-Loss Experiment

The packet-loss experiment evaluated the reliability layer at loss rates of 0%, 5%, 10%, 20%, and 30%, using a 512 KB payload.

**Measured Results**

| Packet Loss (%) | Time (s) | Goodput (kB/s) | Retransmissions | Packets Sent | Transfers Correct |
|---:|---:|---:|---:|---:|---:|
| 0 | 0.40 | 1282 | 0 | 512 | 3/3 |
| 5 | 1.97 | 264 | 60 | 547 | 3/3 |
| 10 | 3.07 | 167 | 135 | 580 | 3/3 |
| 20 | 4.51 | 114 | 277 | 631 | 3/3 |
| 30 | 7.66 | 67 | 516 | 735 | 3/3 |

**Figures**

- Packet-loss transfer time: `report/figures/fig_loss_time.png`
- Packet-loss goodput: `report/figures/fig_loss_goodput.png`
- Packet-loss retransmissions: `report/figures/fig_loss_retransmits.png`

**Analysis**

The results show that increasing packet loss significantly increases transfer time, from 0.40 seconds at 0% loss to 7.66 seconds at 30% loss, while goodput decreases from 1282 kB/s to 67 kB/s. Retransmissions also increase from 0 to 516 as packet loss rises. Despite the increased retransmission overhead, all transfers succeeded in every tested configuration, with 3 out of 3 successful transfers at each loss rate.

### 9.2 Transmission Window Experiment

The transmission window experiment evaluated window sizes of 1, 2, 4, 8, 16, and 32 packets at a fixed packet-loss rate of 10%, using a 128 KB payload.

**Measured Results**

| Window Size (packets) | Time (s) | Goodput (kB/s) | Retransmissions | Packets Sent | Transfers Correct |
|---:|---:|---:|---:|---:|---:|
| 1 | 5.08 | 25 | 24 | 139 | 3/3 |
| 2 | 3.87 | 34 | 31 | 143 | 3/3 |
| 4 | 2.50 | 52 | 30 | 141 | 3/3 |
| 8 | 2.11 | 61 | 34 | 144 | 3/3 |
| 16 | 1.07 | 120 | 26 | 140 | 3/3 |
| 32 | 0.72 | 181 | 23 | 140 | 3/3 |

**Figure**

- Window-size transfer time: `report/figures/fig_window_time.png`

**Analysis**

With a window size of 1 (stop-and-wait), the average transfer time was 5.08 seconds and goodput was 25 kB/s. Increasing the window size to 32 reduced transfer time to 0.72 seconds and increased goodput to 181 kB/s. This demonstrates that larger transmission windows improve throughput by allowing more packets to remain in flight simultaneously, reducing the waiting time associated with individual acknowledgements.
## 10. Limitations

The benchmark results should be interpreted in the context of the experimental setup.

1. **Localhost testing:** The experiments were conducted over localhost rather than a real network. Therefore, the results do not represent performance over networks with real-world latency, congestion, or variable network conditions.

2. **High packet loss:** The reliability layer failed to complete all three transfers at 30% packet loss. This indicates that the current retransmission policy has limitations under severe packet loss.

3. **Limited trials:** Each configuration was tested three times. More trials would provide a stronger statistical basis for comparing performance.

4. **Controlled conditions:** The benchmark uses controlled packet-loss settings. Real networks may exhibit burst loss, variable latency, and other conditions not represented by this experiment.

5. **Machine dependence:** The measured transfer times and goodput depend partly on the machine and execution environment used for testing.

Overall, the experiments demonstrate that the reliability layer successfully handles the tested packet-loss rates up to 20%, while larger transmission windows improve throughput under the tested conditions. Further testing and tuning would be required to improve reliability under severe packet loss.
