# Results

## 1. Test setup

- Machine: [Hp Probook 445 G8,AMD Ryzen 5 5600U with Radeon Graphics, 8 Gb], Ubuntu [Ubuntu 26.04.1 LTS] under WSL on Windows, Python [Python 3.14.4].
- All peers ran on one computer and talked over UDP on localhost, so there is almost no network delay. The numbers show how the protocol behaves, not the speed of a real network.
- Packet loss was simulated inside the transport (every peer drops that share of its outgoing packets, so ACKs are lost too).
- In the experiments heartbeats were sent every 0.3 s and a peer was declared dead after 1.5 s of silence. The real program uses 1 s and 4 s, so detection takes longer in real use.
- Every experiment was repeated 3 times and the tables show averages. Every downloaded file was compared with the original by SHA-256.

## 2. Download time and number of sources

**Download time vs number of source peers (2.5 MB file)**

| Loss (%) | Sources | Time (s) | Goodput (kB/s) | Sources used | Failovers | Correct |
|---:|---:|---:|---:|---:|---:|---:|
| 0 | 1 | 1.07 | 2275 | 1.0 | 0.0 | 3/3 |
| 0 | 2 | 0.60 | 4086 | 2.0 | 0.0 | 3/3 |
| 0 | 3 | 0.63 | 3874 | 3.0 | 0.0 | 3/3 |
| 0 | 4 | 0.64 | 3827 | 4.0 | 0.0 | 3/3 |
| 5 | 1 | 5.42 | 452 | 1.0 | 0.0 | 3/3 |
| 5 | 2 | 2.75 | 891 | 2.0 | 0.0 | 3/3 |
| 5 | 3 | 2.05 | 1202 | 3.0 | 0.0 | 3/3 |
| 5 | 4 | 1.50 | 1634 | 4.0 | 0.0 | 3/3 |

![Download time vs number of sources](../report/figures/fig_sources_time.png)

Findings:
- Without packet loss, going from 1 to 2 sources cut the time from 1.07 s to 0.60 s (about 44% faster). With 3 and 4 sources the time stayed at 0.63 s and 0.64 s, so there was no further speed-up.
- 5% packet loss made the download much slower: with 1 source it took 5.42 s instead of 1.07 s (about 5 times longer). The number of failovers stayed at 0.0, so the loss was handled by retransmissions in the reliable layer and no chunk had to be requested from another replica.
- More sources did not help without loss beyond 2 sources, because on localhost the limit is the CPU and Python, not the network. On a real network each source adds its own bandwidth. With 5% loss more sources helped a lot: 5.42 s with 1 source, 2.75 s with 2, 2.05 s with 3 and 1.50 s with 4 (3.6 times faster than one source). A likely reason is that lost packets are retransmitted by each source separately, so their waiting times overlap.
- Every download was correct (3/3 in every row of the last column).

## 3. A source crashes during a download

**A source peer crashes during a 5 MB download (5% loss)**

| Scenario | Time (s) | Failovers | Crash happened mid-download | Correct |
|---|---:|---:|---:|---:|
| baseline | 2.81 | 0.0 | 3 of 3 | 3/3 |
| crash | 3.49 | 2.0 | 3 of 3 | 3/3 |

![Download with and without a crash](../report/figures/fig_crash_download.png)

Findings:
- The download took 0.68 s longer when peer 2 was killed (3.49 s instead of 2.81 s, about 24% more).
- On average 2.0 failovers happened, meaning chunks that were requested again from another replica. The baseline had none.
- The crash really happened mid-download in 3 of 3 trials, and the downloaded file was still correct in all of them.

## 4. Restoring two copies after a crash

**Restoring 2 copies of every chunk after a peer crashes (4 peers, 1.5 MB file)**

| Trials | Chunks to copy | Crash detected after (s) | All chunks back to 2 copies after (s) |
|---:|---:|---:|---:|
| 3 | 13 | 1.62 | 4.75 |

![Re-replication after a crash](../report/figures/fig_rereplication.png)

Findings:
- The crash was detected after 1.62 s, which is about a third (34%) of the total time.
- All chunks were back to 2 copies after 4.75 s, and 13 chunks had to be copied on average.
- The time has three parts: failure detection (the dead timeout), a 1.5 s wait for membership to settle, and the copying itself. That leaves roughly 1.6 s for the copying and for updating the chunk tables.
- Only the chunks that the crashed peer held were copied. This is the benefit of rendezvous hashing: with `chunk index mod N` almost every chunk would have moved.

## 5. Reliability under packet loss

See `docs/design_decisions.md` section 9 (tables and figures from the reliability benchmark).

## 6. Summary

- Every downloaded file matched the original SHA-256 in all trials, with and without packet loss and with a source crash.
- 5% packet loss made a single-source download about 5 times slower (1.07 s to 5.42 s), and using 4 sources brought it down to 1.50 s.
- A source crash in the middle of a 5 MB download cost only 0.68 s extra (2.0 failovers on average), and the file was still correct.
- After a peer crash the crash was detected in 1.62 s and two copies of every chunk were back after 4.75 s, copying only the 13 chunks that were affected.

## 7. Limits of these experiments

- One computer and localhost, so the network is fast and has no real delay or bandwidth limit.
- Small number of repeats (3), so small differences are within the noise.
- Simulated loss is random and independent per packet. Real networks lose packets in bursts.
