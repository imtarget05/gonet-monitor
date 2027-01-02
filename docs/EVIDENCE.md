# GoNet Monitor evidence

## Revision and environment

- Repository: `imtarget05/gonet-monitor`
- Base: `main` at `460b573ebc1ef813e941a5e0b8a9e2c6c85f717b`
- Feature branch: `feat/durable-journal-recovery`
- S1 handoff HEAD before S3 integration:
  `b7169890983669fa31cceca7a48032e3e54e3b07`
- S3 implementation/evidence commit:
  `456fe382ada41fc9cebbdd73cab1bc0a6503b441` (local only; not pushed)
- Environment: local macOS; no external service or real network target.

## Commands and observed results

| Command | Result |
|---|---|
| Targeted framing and queue regressions | Pass: framing split/coalesced, truncation, oversize recovery, TCP/UDP ingress, and full-queue tests |
| `go test -count=1 ./...` | Pass: ingest, journal, and monitor packages |
| `go test -race -count=1 ./...` | Pass: all tested packages under race detector |
| `go vet ./...` | Exit 0 |
| `go build -o /tmp/gonet-monitor-s3-final-20270101 ./cmd/gonet-monitor` | Exit 0 |
| `python3 scripts/smoke_history.py /tmp/gonet-monitor-s3-final-20270101` | `PASS: both TCP/UDP events and alerts persisted, stdout matched, restart appended` |
| `python3 scripts/smoke_load.py /tmp/gonet-monitor-s3-final-20270101` | `PASS: reconciled 10,000 uniquely size-coded local events (5,000 TCP frames + 5,000 UDP datagrams); journal matched all identities; all process counters reconciled` |

The targeted command was `go test -count=1 -v -run 'TestTCPFraming|TestServerIngestsTCPAndUDPEvents|TestQueueDropsNewestEventWhenFull' ./internal/ingest`; raw output is in `targeted-framing.txt`.

`TestTCPFramingHandlesSplitAndMultipleFramesAndRejectsTruncation` verifies
multiple and split frames plus truncated-frame rejection.
`TestTCPFramingRejectsOversizeFrameAndContinues` verifies that the 32 KiB
limit rejects an oversized frame and the next valid frame is still ingested.
`TestQueueDropsNewestEventWhenFull` and
`TestMetricsExposeEventLossAndProcessingCounts` verify queue loss accounting
and exposition.

## What this evidence does not establish

The paced load fixture is a local reconciliation smoke, not a throughput or
production benchmark. Unique lengths identify each event within its protocol,
but do not establish event ordering or exactly-once behavior across arbitrary
senders. A high-burst trial missed two UDP datagrams before process reception:
the process reported 5,998/6,000 received, no process drops, and timed out
waiting for the final two. A larger-datagram trial also failed at the local
socket boundary (`Message too long`). Both failed logs are preserved with the
passing run. The JSONL journal does not persist the in-memory queue. On
restart, recent complete event records reconstruct the rolling alert window;
a partial final record is truncated before new appends. This does not provide
sender ordering or exactly-once delivery. The offline out-of-order timestamp
regression verifies rolling-window calculation independently of append order.
This is local unit-test evidence, not sender-order or exactly-once proof.

Raw output files for targeted framing, unit suite, race suite, vet, build,
journal restart, and load experiments are in `docs/evidence/s3-framing/`.
These logs identify their own source SHA; the current recovery-tail and
out-of-order regressions are separately recorded under
`docs/evidence/s3-current-head/`.

No upstream implementation or dependency was added. Changes were
AI-assisted and require owner review. The repository checkout has no root
`LICENSE` file, so redistribution status remains unverified.
