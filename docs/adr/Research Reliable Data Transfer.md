# Research: Reliable Data Transfer over UDP

**Project:** UDP-based P2P group chat and file sharing (Computer Networks CEP, 4-member group)
**Part:** Reliability layer and UDP transport
**Purpose of this document:** a record of the research carried out from the start of the project, the questions asked at each stage, what was learned, and how it changed the design.

## 1. Starting question

The project requires reliable communication, ordering, and duplicate-free delivery for chat and file chunks, but UDP provides none of these. The first question was:

> How does TCP provide reliability, and which parts of that can be rebuilt on top of UDP without a central server?

Sub-questions:
1. What exactly does reliability mean (loss, duplication, reordering, corruption)?
2. Which acknowledgement and retransmission scheme is the right one?
3. How should timeouts be chosen on a LAN?
4. How can several independent flows share one UDP socket?
5. How do BitTorrent-style systems locate and transfer data without a server?
6. What is the minimum needed for a restart-safe protocol?

---

## 2. Sources studied

| Source | Topic | Used for |
|---|---|---|
| Kurose and Ross, *Computer Networking: A Top-Down Approach*, Chapter 3 | Reliable data transfer protocols rdt 1.0 to rdt 3.0, Go-Back-N, Selective Repeat | Basic sliding-window ARQ and the trade-offs between GBN and SR |
| RFC 793, *Transmission Control Protocol* | TCP segment format, sequence numbers, ACK, retransmission | How TCP numbers bytes and acknowledges them |
| RFC 2018, *TCP Selective Acknowledgment Options* | SACK blocks | Basis of the 32-bit SACK bitmap used in our ACK |
| RFC 6298, *Computing TCP's Retransmission Timer* | SRTT, RTTVAR, RTO = SRTT + 4 RTTVAR, minimum and maximum | Basis of our RTO estimator |
| Karn and Partridge (1987), *Improving Round-Trip Time Estimates in Reliable Transport Protocols* | Do not take RTT samples from retransmitted packets | Karn's rule in the engine |
| Jacobson (1988), *Congestion Avoidance and Control* | Variance-based RTO | Background to RFC 6298 (congestion control itself was out of scope) |
| RFC 7323, *TCP Extensions for High Performance* | Timestamps | Studied, not used (no header space); noted as the alternative to Karn's rule |
| RFC 5681, *TCP Congestion Control* | Congestion control | Studied to decide what to leave out (allowed by the assignment) |
| W. Richard Stevens, *TCP/IP Illustrated, Vol. 1* | Practical TCP behaviour, sequence and ACK handling | Checking the expected behaviour of ACKs and retransmissions |
| BitTorrent Enhancement Proposal 3 (BEP 3) | Peer-to-peer file distribution, piece hashes, tracker | How peers request pieces, and the use of hashes to check each piece |
| BitTorrent BEP 5 (DHT), overview | Distributed hash table lookup | Studied for peer discovery; a tracker-less broadcast/bootstrap design was chosen instead |
| Linux `poll(2)`, `recvmsg(2)`, Winsock `WSAPoll` documentation | Timed receive and receive interfaces | Design of the socket wrapper |

---

## 3. Stage by stage research

### Stage 1: What reliability must cover

Reading Kurose and Ross showed that reliable transfer over an unreliable channel needs four things: detection of errors (checksum), acknowledgement, retransmission after timeout, and sequence numbers to remove duplicates and reorder. The first design question was how much of this to implement, given that the assignment allows ignoring congestion control.

**Decision:** implement loss, duplication, reordering, and corruption handling. Leave congestion control out.

### Stage 2: Choosing the ARQ scheme

| Scheme | What the receiver keeps | What is resent after a loss | Result |
|---|---|---|---|
| Stop-and-wait | One packet | The one packet | Too slow: one round trip per packet |
| Go-Back-N | Nothing extra (cumulative ACK only) | Every packet after the lost one | Wastes bandwidth when many packets are in flight |
| Selective Repeat | Buffer of out-of-order packets | Only the lost packet | Efficient, needs a buffer and a way to report the holes |

Selective Repeat was chosen. To report the holes in one small packet, the SACK idea from RFC 2018 was adapted into a fixed 32-bit bitmap, matching a 32-packet window. The window size of 32 was chosen so that the bitmap fits in four bytes.

### Stage 3: Timeouts (RTO)

RFC 6298 gives the smoothed round-trip time and its variance, and sets the timeout to SRTT plus four times the variance. Karn and Partridge showed that RTT samples from retransmitted packets are ambiguous, because an ACK may belong to either copy.

**Decisions:**
- Use the RFC 6298 formula with alpha 1/8 and beta 1/4.
- Clamp the timeout between 50 ms and 2000 ms, because a LAN has round trips of a few milliseconds.
- Apply Karn's rule: no RTT sample from a retransmitted packet.
- Double the timeout on each retry (exponential backoff).

### Stage 4: Sequence numbers, restart, and sessions

The problem found in the research: if a peer restarts on the same IP and port, delayed packets from its old run can be accepted by the new run, because both start at sequence 1. TCP avoids this with random initial sequence numbers and a three-way handshake, and time-wait rules.

A handshake per message was rejected, because it adds a round trip and needs a coordinator for the group. Instead, the initial sequence number is derived from both peers' random incarnation numbers and the stream id. Both sides compute the same value without extra messages.

**Outcome:** a restarted peer gets a new sequence space. Old packets fall outside the receive window. This was confirmed by a test that reproduces the old behaviour (accepting the stale packet in the old mode) and shows the fix.

### Stage 5: Acknowledgement policy

Immediate ACK for every packet is simple but produces one reverse packet per data packet. Measured in the simulator (see the report section, table 8.1):
- With no loss, ACK every 2 packets or 10 ms halves ACK traffic, with no extra retransmissions.
- With loss, the saving is smaller, because gaps and duplicates must be acknowledged at once.

**Decision:** delayed ACK with a 10 ms timer, immediate ACK for gaps, duplicates, and FIN.

### Stage 6: Socket and I/O design

Reading the `poll` and `recvmsg` man pages, and the Winsock `WSAPoll` documentation, showed that a socket can be non-blocking while waits are done with a timeout. This gives exact timeouts and avoids a thread stuck inside a blocking receive.

Winsock also has the known behaviour that an ICMP error from an earlier send is reported as a receive error on the next call (`WSAECONNRESET`). The fix (`SIO_UDP_CONNRESET`) was found in the Winsock documentation.

**Decision:** one socket per process, non-blocking, with a thin C wrapper that hides the operating system types. Engine code never touches the socket.

### Stage 7: Authentication research

CRC-16 detects accidental corruption, not forgery. TLS and DTLS were studied as options. They need certificates or a handshake for every peer, which does not fit a decentralised group. A shared-key scheme with HMAC-SHA256 was chosen as an optional layer.

**Limit learned:** a shared key means every member can impersonate another. Per-peer signatures (for example Ed25519) would fix this, and are listed as future work.

### Stage 8: Peer discovery and file distribution (BitTorrent)

BEP 3 shows how pieces are requested from several peers, and how each piece is checked against a hash. This idea was used for the file module: a whole-file SHA-256 in the manifest, verified after download. BEP 5 (DHT) was studied as an option for discovery without a tracker. It was judged too large for the assignment, and a bootstrap peer plus LAN broadcast was chosen.

### Stage 9: Serialisation

Protocol Buffers was considered for the messages. It was rejected for the header, because the assignment fixes a 16-byte header with bit-level fields, and protobuf uses variable-size integers. Payloads are packed manually in big-endian order, with no padding, so each message has a known size.

---

## 4. Comparison: our design against the studied protocols

| Feature | TCP (RFC 793, 2018, 6298) | BitTorrent (BEP 3) | Our design |
|---|---|---|---|
| Transport | Byte stream over IP | Messages over TCP or uTP | Message-based over UDP |
| Loss recovery | Cumulative ACK plus SACK blocks | Request missing pieces | Selective Repeat, SACK bitmap |
| Window | Dynamic, congestion controlled | Per-connection request queue | Fixed 32 packets |
| RTO | RFC 6298 | Not applicable (TCP underneath) | RFC 6298 formula, LAN clamp, Karn's rule |
| Sequence start | Random ISN with handshake | Not applicable | Derived from incarnations, no handshake |
| Integrity | Checksum (16-bit) | SHA-1 per piece | CRC-16 per packet, SHA-256 per file |
| Authentication | None in TCP | Peer identity by hash | Optional HMAC group key |
| Encryption | None in TCP | None in base protocol | None (flag reserved and rejected) |
| Discovery | Not applicable | Tracker or DHT | Bootstrap peer and LAN broadcast |

---

## 5. Key lessons

1. **Restart safety must be designed in.** Random or derived starting sequence numbers are needed, not only cleared state.
2. **Karn's rule matters.** Without it, the RTO becomes wrong after loss.
3. **A bitmap is enough for selective acknowledgement** when the window is small (32 packets).
4. **Local failures are not remote failures.** A socket that cannot send must not cause a healthy peer to be declared dead.
5. **Delayed ACK saves traffic** when there is no loss, but gaps must be acknowledged at once.
6. **Keeping the protocol logic away from the socket** makes testing possible on a simulated network.

---

## 6. Open questions and future work

- Per-peer signatures instead of a shared group key.
- Timestamps (RFC 7323) to avoid the Karn ambiguity.
- Congestion control, if the course allows it later.
- Behaviour on a real Wi-Fi or congested LAN (not yet measured).
- Windows runtime test of the socket wrapper (compiled, not yet run).

---

## 7. Where the research was applied

| Research topic | Implemented in |
|---|---|
| Selective Repeat and SACK | `reliability/src/reliability_engine.cpp`, `sack_bitmap.cpp` |
| RTO and Karn's rule | `reliability/src/rtt_estimator.cpp` |
| Ring buffers for the window | `reliability/src/ring_buffer.cpp` |
| Derived initial sequence and sessions | `reliability/include/protocol.hpp` (`deriveInitialSequence`) |
| Delayed ACK policy | `reliability/src/reliability_engine.cpp` (`processDataPacket`) |
| Non-blocking I/O with poll | `net/src/udp_wrapper.c` |
| Optional authentication | `reliability/include/auth.hpp`, `protocol.hpp` |
| File hash for integrity | `auth.hpp` (`sha256`), `protocol.hpp` (`FileManifest`) |
