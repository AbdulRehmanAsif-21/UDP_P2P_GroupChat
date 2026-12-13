
**Replication factor R (2.5 MB file, 4 peers, then one peer crashes)**

| R | Share time (s) | Data stored (MB) | Network traffic while sharing (MB) | Download survives 1 crash |
|---:|---:|---:|---:|---:|
| 1 | 1.62 | 2.50 | 2.19 | 0/3 |
| 2 | 2.71 | 5.00 | 3.84 | 3/3 |
| 3 | 3.34 | 7.50 | 5.99 | 3/3 |

**Chat latency, idle and during a file download (100 messages, 10 per second)**

| Condition | Median (ms) | 95th percentile (ms) | Max (ms) | Delivered | File throughput (MB/s) |
|---|---:|---:|---:|---:|---:|
| idle | 12.4 | 22.2 | 30.1 | 900/900 | 0.00 |
| under file transfer | 21.3 | 49.8 | 91.1 | 900/900 | 2.31 |
