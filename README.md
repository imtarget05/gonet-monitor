# GoNet Monitor

GoNet Monitor is a local network-event ingestion demo written in Go. It accepts TCP byte streams and UDP datagrams, turns each read into an event, and emits a JSON alert when the configured event count is reached within a rolling time window.

The current version ingests synthetic TCP/UDP traffic and optionally persists events and alerts to an append-only local JSONL journal. It does not inspect arbitrary host traffic, expose a WebSocket dashboard, or claim benchmark results.

## Run locally

```sh
go run ./cmd/gonet-monitor -tcp 127.0.0.1:9000 -udp 127.0.0.1:9001 -window 10s -threshold 5 -history ./events.jsonl
```

The process writes one JSON record per received event and an additional record when an alert fires. With `-history`, records are appended and synced before stdout; restart appends to the same file but does not restore the in-memory alert window. Stop it with Ctrl+C.

The event queue is bounded at 1,024 entries. If it is full, the newest event is dropped rather than allowing an unbounded number of blocked producers. TCP connections are capped at 128; excess connections are rejected. Counters are exposed at `http://127.0.0.1:9100/metrics` by default. Set `-metrics ""` to disable the endpoint. Keep a custom metrics address on a trusted interface.

Send a TCP event:

```sh
printf 'hello' | nc 127.0.0.1 9000
```

Send a UDP event:

```sh
printf 'hello' | nc -u -w 1 127.0.0.1 9001
```

## Optional local event history

```sh
go run ./cmd/gonet-monitor -tcp 127.0.0.1:9000 -udp 127.0.0.1:9001 -threshold 2 -history events.jsonl
```

The journal is created with mode 0600, rejects broader permissions on existing
files, and appends each JSON record across process restarts. Each record is
fsynced before it is printed to stdout; an append/sync error stops the
process rather than silently reporting success. Keep the journal in a
trusted private directory, allow only one writer, and monitor/rotate
storage externally while stopped. It contains peer addresses, byte counts,
timestamps and alerts (not packet payloads). A crash can leave a partial
final record; rolling-alert state is not restored, and ingress events in
memory at shutdown can be lost. This is not a durable message broker.

## Run with Docker Compose

```sh
docker compose up --build
```

TCP is exposed on port 9000 and UDP on port 9001. Use Ctrl+C to stop the service.

## Verify

```sh
go test ./...
go test -race ./...
go build -o /tmp/gonet-monitor ./cmd/gonet-monitor
python3 scripts/smoke_history.py /tmp/gonet-monitor
```

## Current design

```text
TCP clients -> TCP listener --\
                               -> buffered event channel -> rolling-window rules -> JSON stdout
UDP clients -> UDP listener --/
```

- TCP and UDP listeners run concurrently.
- Each TCP read and UDP datagram becomes a `monitor.Event`.
- A buffered channel decouples socket reads from rule evaluation and JSON output.
- The monitor uses a mutex-protected rolling event window and emits once per threshold crossing.
- Context cancellation closes listeners and active TCP connections.
- Metrics distinguish received, enqueued, dropped, processed, active TCP connections, and rejected connections. The counters are process-local.

## Next increments

1. Add a bounded queue policy and observable drop/backpressure metrics.
2. Add retention, crash-recovery checks and a PostgreSQL query store.
3. Stream events and alerts to a WebSocket dashboard.
4. Add reproducible load benchmarks before publishing performance claims.
