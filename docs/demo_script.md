# Live Demo Script

Total time: about 8 minutes. Both partners should rehearse it at least 3 times before the demo.

## Before the demo (10 minutes earlier)

1. Fresh start: `rm -rf data` and close old peers.
2. `bash scripts/make_demo_files.sh` (3 MB, 2.5 MB and 8 MB files).
3. Open 4 terminals in the project folder. Label them T1 to T4. Make the font large.
4. Start the peers: T1 `python3 src/peer.py --id 1`, T2 `--id 2`, T3 `--id 3`, T4 `--id 4`.
5. In T1 run `/share demo_files/demo_big.bin` and wait for `shared 'demo_big.bin'`. This 8 MB file is for the crash scene.
6. In T2 pre-type `/crash` but **do not press Enter** (it waits for scene 6).
7. On two computers: use `--bootstrap` (see README) and test it once beforehand.

## Scene 1: Peers find each other (30 s)

Say: "There is no server. Peers find each other with broadcast and heartbeats."

T1: `/peers` shows peers 1 to 4. The terminals printed lines like `+ peer3 (id 3) joined`.

## Scene 2: Group chat, private chat, packet loss (1 min)

T1: `hello everyone`. It appears in T2, T3 and T4.
T2: `/msg 3 only for you`. It appears only in T3.

Say: "Now we make the network bad." In T1 run `/loss 0.3`, then send `1`, `2`, `3`, `4`, `5` as separate messages. They still arrive in order, without duplicates, in the other terminals. Run `/stats` in T1 and show the retransmission counter. Run `/loss 0` afterwards.

## Scene 3: Share files (1 min)

T2: `/share demo_files/demo2.bin`. Wait for `shared 'demo2.bin'`.
T1: `/share demo_files/demo1.bin`.
T3: `/files` lists all three files (demo_big, demo1, demo2) with their chunk counts.

## Scene 4: Chunks are spread out and replicated (1 min)

Run `/chunks` in all four terminals for demo1.bin.

Say: "No peer holds the whole file. Every chunk is on exactly 2 peers, so the four numbers add up to 2 times the number of chunks." (The chunk count is shown by `/files`, for example 46.)

## Scene 5: Multi-source download (1 min)

T4: `/download demo1.bin`. The output shows chunks per peer, so the chunks came from several peers at once.

In another terminal, in the project folder:

```bash
sha256sum demo_files/demo1.bin data/peer4/downloads/demo1.bin
```

The two hashes are identical.

## Scene 6: Kill a peer during a download (2 min) (the main scene)

1. In T1, T2, T3 and T4 run `/loss 0.1`. This slows the download down so the crash happens in the middle.
2. T4: `/download demo_big.bin` and **immediately** go to T2 and press Enter on the pre-typed `/crash`.
3. T4 keeps going and finishes with `downloaded 'demo_big.bin' ...` and `saved to ...`.
4. T1 and T3 print `- peer2 (id 2) left or crashed`.
5. Check the file:

```bash
sha256sum demo_files/demo_big.bin data/peer4/downloads/demo_big.bin
```

Say: "Peer 2 died while it was sending us chunks. The downloader noticed the missing answers and asked the other replica of each chunk, so the file is complete and correct."

## Scene 7: The storage repairs itself (1 min)

Wait about 8 seconds, then run `/chunks` in T1, T3 and T4. For demo_big.bin the numbers add up to 2 times the number of chunks again (246 for 123 chunks). The lost copies were re-created on the surviving peers.

Optional: in T3 run `/quit`, and wait 3 seconds. Run `/chunks` in T1 and T4. The sum is still 2 times the number of chunks, because T3 handed its chunks over before leaving.

## If something goes wrong

| Problem | What to do |
|---|---|
| Peer does not appear | Wait 5 s. If still missing, restart it with `--bootstrap 127.0.0.1:5001` |
| Download finished before the crash | Run `/loss 0.2` everywhere and repeat. Or download a second time after restarting peer 2 |
| `/crash` pressed too late or too early | Restart peer 2 (`python3 src/peer.py --id 2`) and repeat scene 6 |
| Two computers cannot see each other | Use a phone hotspot, or run all peers on one computer |
| Everything fails | Show the saved recording and the test output (`python3 tests/test_failover.py`) |

Record a screen video of a successful rehearsal as a backup.
