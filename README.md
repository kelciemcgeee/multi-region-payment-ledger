# Multi-Region Idempotent Payment Settlement Ledger

**Author:** Kelcie McGee  
**Language & Focus:** Go 1.26+ · Double-Entry Accounting · Idempotency · Request Coalescing

## Overview

`multi-region-payment-ledger` models the core concurrency and data-integrity primitives behind high-availability payment settlement services:
1. **Strict Idempotency with SHA-256 Payload Fingerprinting:** Network retries carrying the same `IdempotencyKey` safely replay the committed `JournalEntry` without double-debiting, while mutated parameters reusing an existing key are deterministically rejected (`ErrIdempotencyConflict` / HTTP `409 Conflict` semantics).
2. **Atomic Double-Entry Conservation:** Every settlement debits and credits paired accounts atomically, preserving strict zero-sum monetary conservation ($\sum \text{Balances} = \text{const}$) under high goroutine contention.
3. **Singleflight Read Coalescing:** Collapses concurrent hot-merchant balance queries into a single underlying storage read, preventing cache-stampede tail-latency (`p99`) spikes on hot partition keys.

---

## Verification & Simulation

```bash
git clone [https://github.com/kelciemcgeee/multi-region-payment-ledger.git](https://github.com/kelciemcgee/multi-region-payment-ledger.git)
cd multi-region-payment-ledger

# Run race-detector concurrency & idempotency tests
go test -race -v ./...

# Execute 1,000-transfer multi-region simulation and emit output/settlement_simulation.json
go run ./cmd/sim
```
