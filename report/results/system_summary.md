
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

**A source peer crashes during a 5 MB download (5% loss)**

| Scenario | Time (s) | Failovers | Crash happened mid-download | Correct |
|---|---:|---:|---:|---:|
| baseline | 2.81 | 0.0 | 3 of 3 | 3/3 |
| crash | 3.49 | 2.0 | 3 of 3 | 3/3 |

**Restoring 2 copies of every chunk after a peer crashes (4 peers, 1.5 MB file)**

| Trials | Chunks to copy | Crash detected after (s) | All chunks back to 2 copies after (s) |
|---:|---:|---:|---:|
| 3 | 13 | 1.62 | 4.75 |
