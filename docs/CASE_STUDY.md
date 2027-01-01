# Making Bursty TCP/UDP Ingestion Loss-Accountable

## Problem and architecture

The Go service receives TCP reads and UDP datagrams while one consumer evaluates a rolling alert window and writes JSON. Blocking producers indefinitely would turn bursts into unbounded goroutines or memory pressure; silently dropping events would hide loss.

```text
TCP/UDP listeners -> bounded 1,024-event queue -> evaluator -> optional fsynced JSONL -> stdout
                            |                           |
                   received/enqueued/dropped       processed counters
```

The current policy drops the newest event if the queue is full and rejects TCP connections above 128 active connections. Process-local metrics expose received, enqueued, dropped, processed, active connections, and rejected connections without peer-address labels. The optional JSONL journal is written and synced before stdout.

## Verification and limits

At commit `121fa88515f475a046ca44c747fa5fed1b272bc5`, `go test ./...`, `go test -race ./...`, `go vet ./...`, and `go build ./...` passed. The local `scripts/smoke_history.py` run verified one TCP event and one UDP event per process, alert output, append across restart, and stdout/journal parity.

Unit tests verify drop accounting when the bounded queue is full and the metrics exposition. This evidence does not establish a 10,000-event throughput figure, exact UDP sender-to-receiver delivery, or a duplicate-free protocol: TCP reads are events (not framed application messages), UDP can be lost by the host kernel, and the event schema does not carry sender sequence IDs.

The journal is not a durable queue. A crash can lose in-memory queued events; restart does not restore rolling alert state; each sync can constrain throughput. Metrics reset on process restart. A partial trailing JSONL record is not repaired automatically.

## Source map and attribution

- `internal/ingest/server.go`: bounded enqueue policy, connection cap, counters.
- `internal/ingest/metrics.go`: process-local Prometheus text exposition.
- `cmd/gonet-monitor/main.go`: event persistence, shutdown drain, and metrics listener.
- `internal/journal/`: private append-only JSONL persistence and error handling.
- `internal/ingest/server_test.go`, `internal/journal/journal_test.go`, and `scripts/smoke_history.py`: unit and local restart evidence.
- The changes were AI-assisted; the owner should review before publication. No upstream library or dependency was added in this implementation.
