# GoNet Monitor

GoNet Monitor is a local network-event ingestion demo written in Go. It accepts newline-delimited TCP frames and UDP datagrams, turns each complete frame/datagram into an event, and emits a JSON alert when the configured event count is reached within a rolling time window.

The current version ingests synthetic TCP/UDP traffic and optionally persists events and alerts to an append-only local JSONL journal. It does not inspect arbitrary host traffic, expose a WebSocket dashboard, or claim benchmark results.

## Run locally

```sh
go run ./cmd/gonet-monitor -tcp 127.0.0.1:9000 -udp 127.0.0.1:9001 -window 10s -threshold 5 -history ./events.jsonl
```

The process writes one JSON record per received event and an additional record when an alert fires. With `-history`, records are appended and synced before stdout; restart appends to the same file but does not restore the in-memory alert window. Stop it with Ctrl+C.

The event queue is bounded at 1,024 entries. If it is full, the newest event is dropped rather than allowing an unbounded number of blocked producers. TCP connections are capped at 128; excess connections are rejected. Counters are exposed at `http://127.0.0.1:9100/metrics` by default. Set `-metrics ""` to disable the endpoint. Keep a custom metrics address on a trusted interface.

Send a TCP event:

```sh
printf 'hello\n' | nc 127.0.0.1 9000
```

Send a UDP event:

```sh
printf 'hello' | nc -u -w 1 127.0.0.1 9001
```

## Optional local event history

```sh
go run ./cmd/gonet-monitor -tcp 127.0.0.1:9000 -udp 127.0.0.1:9001 -threshold 2 -history events.jsonl
```

TCP frames are limited to 32 KiB before the newline delimiter. Oversized and
truncated frames are discarded and counted by `gonet_tcp_framing_errors_total`.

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
go vet ./...
go build -o /tmp/gonet-monitor ./cmd/gonet-monitor
python3 scripts/smoke_history.py /tmp/gonet-monitor
python3 scripts/smoke_load.py /tmp/gonet-monitor
```

The local load smoke sends 10,000 paced synthetic events (5,000 TCP frames and
5,000 UDP datagrams). Unique frame/datagram lengths encode event identity
within each protocol, and the fixture checks the journal against all 10,000
identities plus received/enqueued/processed/drop/rejection/framing counters.
This is a loss/reconciliation smoke, not a throughput benchmark or proof of
sender ordering or non-local network delivery. An earlier larger UDP burst
lost two datagrams before process reception; that failed run is retained in
the evidence directory.

## Current design

```text
TCP clients -> TCP listener --\
                               -> bounded queue -> rolling-window rules -> journal (optional) -> stdout
UDP clients -> UDP listener --/        |
                                 drop counter + process-local metrics
```

- TCP and UDP listeners run concurrently.
- Each newline-delimited TCP frame and UDP datagram becomes a `monitor.Event`.
- A buffered channel decouples socket reads from rule evaluation and JSON output.
- The monitor uses a mutex-protected rolling event window and emits once per threshold crossing.
- Context cancellation closes listeners and active TCP connections.
- Metrics distinguish received, enqueued, dropped, processed, active TCP connections, rejected connections, and TCP framing errors. The counters are process-local.

## Next increments

1. Add retention and crash-recovery checks for partial final journal records.
2. Add a query store only if the local JSONL history no longer fits the intended lab.
3. Stream events and alerts to a WebSocket dashboard.
4. Add reproducible load benchmarks before publishing performance claims.

The measured behavior and limits are documented in [the case study](docs/CASE_STUDY.md), [interview notes](docs/INTERVIEW.md), and [handoff](docs/HANDOFF.md).
