# P2P UDP Group Communication & Distributed File Sharing System

Serverless multi-party peer-to-peer chat and distributed file-sharing application built strictly over **POSIX BSD UDP sockets (`AF_INET`, `SOCK_DGRAM`)** in C++17.

## Core Features
* **Decentralized Mesh:** Peer discovery via LAN multicast (`239.255.42.42:8888`), broadcast, or `--bootstrap <ip:port>` with SWIM-style heartbeat/gossip failure detection (`ALIVE` $\rightarrow$ `SUSPECT` $\rightarrow$ `DEAD`).
* **Reliable Multiplexed UDP:** Custom 28-byte big-endian framing (`CRC-32`, `1200 B` MTU fragmentation), Selective Repeat with `SACK` bitmasks, RFC 6298 adaptive RTO, and separate logical streams (`StreamID 0` control, `1` chat, `>= 2` file data).
* **Ordered Group & Private Chat:** Lamport-timestamped total-order group broadcast (`/msg`) and direct peer-to-peer messaging (`/pm`).
* **Distributed Storage & Multi-Source Failover:** Fixed `64 KB` chunking, `SHA-256` chunk/file integrity, Rendezvous (HRW) placement ($R \ge 2$ replicas, no full copy on a single peer for $N \ge 3$), Rarest-First parallel downloads (`/get`), and automatic self-healing re-replication on node failure.

## Quick Start

### Build
```bash
make clean && make
