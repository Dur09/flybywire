# flybywire

> An experimental, offline-first survival layer for frontline operational apps—packaged as both an embeddable Go SDK (`flybywire.Node[T]`) and a standalone sidecar binary (`flybywired`).

Inspired by aircraft fly-by-wire control loops and sparked by the December 2026 cloud storage outage that grounded hundreds of flights, `flybywire` keeps local terminals (airport gates, clinic desks, retail POS, warehouse scanners) operational when primary cloud APIs go dark.

## How It Works
1. **Rolling SQLite WAL Cache (`modernc.org/sqlite`):** Caches active operational records locally with zero CGO dependencies.
2. **Automatic Circuit Breaker:** Switches seamlessly between `ONLINE`, `SURVIVAL_OFFLINE`, and `RECOVERING` modes.
3. **Zero-Internet LAN Mesh (`mDNS` + Static Peers):** Terminals on the same local network discover each other and gossip signed mutations in milliseconds—using Hybrid Logical Clocks (HLC) to prevent duplicate seat/room/bay assignments offline.
4. **Ed25519 Signed Outbox Replay:** Queues every offline mutation cryptographically and replays them chronologically once the cloud recovers.

## Option 1: Embeddable Go SDK
```bash
go get [github.com/Dur09/flybywire@v0.1.2](https://github.com/Dur09/flybywire@v0.1.2)
```
## Prior Art & Why `flybywire` Exists
Offline-first edge sync isn't a new concept—major airlines and retailers solve it with heavy commercial stacks:
- **Commercial P2P Edge Databases** (e.g., *Ditto*, *Couchbase Lite*): Embed local databases with LAN/Bluetooth mesh sync and CRDTs.
- **Legacy Local Departure Control Systems (L-DCS)** (e.g., *Amadeus Altéa Local Contingency*, *Embross Odyssey*): On-premise airport servers that cache PNL/ADL manifests—often skipped by leaner cloud-native carriers due to hardware and licensing cost.
- **Cloud-Tethered SQLite Sync** (e.g., *PowerSync*, *ElectricSQL*): Great local SQLite + outbox replay, but dependent on a central sync relay rather than peer-to-peer LAN gossip.

**`flybywire`'s niche:** Combining **zero-CGO SQLite WAL + LAN mDNS/Static Mesh + HLC exclusive-slot tie-breaking + Ed25519 signed audit logs** into a single MIT-licensed Go library and sidecar binary (`flybywired`) with zero vendor lock-in.

## Known Operational Hurdles & Roadmap
Because this is an early weekend prototype, several production edge cases are intentionally left on the roadmap:
1. **Enterprise Wi-Fi Client Isolation:** Airport/hospital VLANs often block UDP multicast (`5353`). `flybywire` already supports `--peers` static fallback; a lightweight local LAN relay mode is planned.
2. **Physical Split-Brain ("Printed Boarding Pass" Race):** HLC deterministically resolves slot collisions once peers gossip, but physical handoffs need a pre-commit quorum check (e.g., 200ms peer ACK) or immediate agent conflict alerts.
3. **PII Compliance & Auto-Purge (GDPR / DPDP / HIPAA):** Local SQLite caches need TTL auto-purging post-shift/departure and SQLCipher or OS-level volume encryption at rest.
4. **Thundering Herd & Quarantine Replay:** Cloud recovery across hundreds of terminals needs jittered exponential backoff and a server-side quarantine queue for mutations invalidated by pre-outage mobile cancellations.
