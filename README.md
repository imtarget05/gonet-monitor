# GoNet Monitor

GoNet Monitor is a local network-event ingestion demo written in Go. It accepts TCP byte streams and UDP datagrams, turns each read into an event, and emits a JSON alert when the configured event count is reached within a rolling time window.

The current version is an MVP: it does not inspect arbitrary host traffic, persist history, expose a WebSocket dashboard, or claim benchmark results.

## Run locally

```sh
go run ./cmd/gonet-monitor -tcp 127.0.0.1:9000 -udp 127.0.0.1:9001 -window 10s -threshold 5
```

The process writes one JSON record per received event and an additional record when an alert fires. Stop it with Ctrl+C.

Send a TCP event:

```sh
printf 'hello' | nc 127.0.0.1 9000
```

Send a UDP event:

```sh
printf 'hello' | nc -u -w 1 127.0.0.1 9001
```

## Run with Docker Compose

```sh
docker compose up --build
```

TCP is exposed on port 9000 and UDP on port 9001. Use Ctrl+C to stop the service.

## Verify

```sh
go test ./...
go test -race ./...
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

## Next increments

1. Add a bounded queue policy and observable drop/backpressure metrics.
2. Persist event history in PostgreSQL.
3. Stream events and alerts to a WebSocket dashboard.
4. Add reproducible load benchmarks before publishing performance claims.
