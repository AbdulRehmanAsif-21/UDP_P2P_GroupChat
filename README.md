# UDP_P2P_GroupChat
## Quick start
```bash
python3 src/peer.py --id 1          # terminal 1
python3 src/peer.py --id 2          # terminal 2 (3, 4 ... the same way)
```
Type text to chat. `/help` lists all commands (`/share`, `/files`, `/download`, `/peers`, `/crash`, `/quit`).
Across machines: `python3 src/peer.py --id 2 --port 5001 --bootstrap <ip-of-peer-1>:5001`
