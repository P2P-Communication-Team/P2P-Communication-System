# P2P UDP Group Communication & Distributed File Sharing System

Serverless multi-party peer-to-peer chat and distributed file-sharing application built strictly over **POSIX BSD UDP sockets (`AF_INET`, `SOCK_DGRAM`)** in C++17.

---

## Core Features
* **Zero-Server Mesh Topology:** Peers discover each other via LAN multicast (`239.255.42.42:8888`), broadcast, or `--bootstrap <IP:PORT>` with SWIM-style heartbeat/gossip failure detection (`ALIVE` -> `SUSPECT` -> `DEAD`).
* **Custom Reliable UDP Transport:** 28-byte big-endian framing (`CRC-32`, `1200 B` MTU fragmentation), Selective Repeat with `SACK` bitmasks, RFC 6298 adaptive RTO, and logical stream multiplexing (`StreamID 0` control, `1` chat, `>= 2` file transfers).
* **Ordered Group & Private Messaging:** Lamport-timestamped total-order group broadcast (`/msg`) and direct peer-to-peer private messaging (`/pm`), with optional `--key <PASSPHRASE>` session encryption.
* **Distributed Chunk Storage & Failover:** Fixed `64 KB` chunking (`>= 2 MiB` shared files), per-chunk and whole-file `SHA-256` verification, Rendezvous (HRW) placement ($R \ge 2$ replicas, no single node stores 100% of a file for $N \ge 3$), Rarest-First multi-source parallel `/download`, `CHUNK_NACK` mid-transfer failover, and automatic self-healing re-replication.

---

## Build Instructions

### Prerequisites
* Linux environment (Ubuntu 22.04+, VMware/VirtualBox Ubuntu, or WSL2)
* `g++` with C++17 support (`GCC 9+`) and `make`
* POSIX threads (`-pthread`) — zero external networking libraries

### Compile
```bash
make clean && make
```
This compiles the executable at `./build/p2p_node`.

---

## Running the Application

### CLI Usage
```text
./build/p2p_node [--port PORT] [--bootstrap IP:PORT] [--key PASSPHRASE]
```

---

### Option 1: Single-PC Multi-Terminal Swarm (Localhost)
Run each peer inside its own subdirectory so each node maintains an isolated local chunk store:

* **Terminal 1 (Seed Peer):**
  ```bash
  mkdir -p peer1 && cd peer1
  ../build/p2p_node --port 8081
  ```
* **Terminal 2 (Peer 2):**
  ```bash
  mkdir -p peer2 && cd peer2
  ../build/p2p_node --port 8082 --bootstrap 127.0.0.1:8081
  ```
* **Terminal 3 (Peer 3):**
  ```bash
  mkdir -p peer3 && cd peer3
  ../build/p2p_node --port 8083 --bootstrap 127.0.0.1:8081
  ```
* **Terminal 4 (Peer 4):**
  ```bash
  mkdir -p peer4 && cd peer4
  ../build/p2p_node --port 8084 --bootstrap 127.0.0.1:8081
  ```

*(Optional: Append `--key <PASSPHRASE>` on every peer to enable passphrase-authenticated communication.)*

---

### Option 2: Multi-PC Swarm Over Wi-Fi / Mobile Hotspot
1. Connect all laptops to the **same Wi-Fi network or mobile hotspot** (ensure AP/client isolation is turned off).
2. Expose each Linux instance directly to the hotspot subnet:
   * **VMware / VirtualBox Ubuntu:** Set the VM Network Adapter to **Bridged** mode and refresh DHCP (`sudo dhclient -r && sudo dhclient`).
   * **WSL2 (Windows 11 22H2+):** Enable `networkingMode=mirrored` in `C:\Users\<User>\.wslconfig` and restart WSL (`wsl --shutdown`).
3. On **PC 1 (Seed Peer)**, check its hotspot IPv4 address (`hostname -I`, e.g., `192.168.43.101`), open UDP ports `8080–8090` and `8888`, and start the seed node:
   ```bash
   sudo ufw allow 8080:8090/udp
   sudo ufw allow 8888/udp
   ./build/p2p_node --port 8081
   ```
4. On **PC 2, PC 3, and PC 4**, open the same UDP ports and join via PC 1's hotspot IP:
   ```bash
   # PC 2
   ./build/p2p_node --port 8082 --bootstrap 192.168.43.101:8081

   # PC 3
   ./build/p2p_node --port 8083 --bootstrap 192.168.43.101:8081

   # PC 4
   ./build/p2p_node --port 8084 --bootstrap 192.168.43.101:8081
   ```
5. Run `/peers` on any node to confirm all machines are connected and `ALIVE`.

---

## Interactive CLI Commands

| Command | Description |
|---|---|
| `/peers` | List `[SELF]` and all discovered peers (`ID`, `IP:Port`, `State`) |
| `/msg <text>` | Broadcast a Lamport-ordered message to all `ALIVE` group peers |
| `/pm <peer> <text>` | Send a direct reliable private message to a target peer |
| `/share <filepath>` | Split file (`>= 2 MiB`) into `64 KB` chunks, replicate via HRW ($R \ge 2$), and announce |
| `/files` | List all files announced in the swarm catalog with `file_id` and chunk count |
| `/chunks [file_id]` | Inspect per-peer chunk distribution and replication factor |
| `/download <file_id> [out_path]` | Download chunks in parallel from `ALIVE` holders, reassemble, and verify `SHA-256` |
| `/loss <0-100>` | Set simulated outbound packet loss percentage at runtime |
| `/stats` | Show transport metrics (packets sent/received, retransmissions, SACKs, SRTT/RTO) |
| `/quit` | Shut down the peer cleanly |

---

## Quick Verification Workflow
1. **Group & Private Chat:** Run `/msg Hello swarm!` on `8081` and `/pm <peer_id> Private note` on `8082`.
2. **Distributed File Share & Reassembly:**
   ```bash
   # Generate a 2.2 MB test file (> 2 MiB minimum)
   dd if=/dev/urandom of=test_payload.bin bs=1000 count=2200
   ```
   * On **Peer 1 (`8081`):** `/share test_payload.bin` -> outputs `shared test_payload.bin id=<file_id> chunks=34`
   * On **Peer 3 (`8083`):** `/download <file_id> downloaded.bin` -> saves reassembled file and verifies `SHA-256`
   * Verify byte-for-byte integrity:
     ```bash
     sha256sum test_payload.bin downloaded.bin
     ```

---

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `UDP socket creation failed` | Another process is already bound to `--port`, or sandbox restrictions block sockets. | Pick an unused port (`--port 8085`) or run in a standard WSL2/Linux terminal. |
| Peers don't discover each other over Hotspot | VM is in NAT mode (`172.x.x.x` / `192.168.152.x`), firewall blocks UDP, or hotspot AP isolation is on. | Switch VM to **Bridged** mode, run `sudo ufw allow 8080:8090/udp && sudo ufw allow 8888/udp`, and turn off AP isolation on the hotspot. |
| `/share` rejects file | Shared files must be at least `2 MiB` (`2,097,152` bytes). | Test with a file `>= 2.1 MB` (e.g., `dd if=/dev/urandom of=test.bin bs=1M count=3`). |
| `/download` fails reassembly | Peer was launched in the same working directory as another peer, overwriting chunk files. | Run each local peer inside its own subdirectory (`mkdir peer1 && cd peer1`). |

---

## Repository Structure
* `src/` — C++17 protocol framing, reliable UDP transport (`udp_wrapper`), gossip membership, HRW storage & reassembly (`src/storage/`), and CLI node entry point (`src/main.cpp`).
* `build/` — Compiled binaries and object files (`./build/p2p_node`).
* `scripts/` — Automated multi-node performance benchmark suite (`benchmark_p2p.py`) and chart generator (`generate_benchmark_charts.py`).
* `docs/` — Architecture & protocol design documentation and experimental performance reports (`P2P-99_Performance_Benchmarking_Report.md`, `benchmarks/`).
