# Changelog

## [0.2.0-beta] - 2026-12-13

### Added
- Dynamic chunk rebalancing (`R >= 2`) triggered on peer `JOIN` events (`P2P-86`).
- Proactive Rendezvous (HRW) replica handoff prior to graceful `LEAVE` broadcast (`P2P-87`).
- Sprint 3 transport congestion control, failover handling, and multi-node integration across Linux/WSL2 and Windows.

### Fixed
- Eliminated duplicate `FILE_ANNOUNCE` / `BITFIELD` broadcasts per peer on repeated `JOIN` / `PEER_LIST` events (`P2P-88`).
- Triaged and verified Sprint 3 critical/high integration, congestion, and failover bugs (`P2P-93`).
