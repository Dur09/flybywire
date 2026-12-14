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
go get [github.com/Dur09/flybywire@v0.1.0](https://github.com/Dur09/flybywire@v0.1.0)