# GoNet MVP TDD evidence

## User journey

As an operator, I want to receive TCP and UDP event summaries and threshold alerts, so that I can observe simulated network activity locally.

## Test evidence

| Behavior | Test | RED evidence | GREEN evidence |
|---|---|---|---|
| Emit once when the rolling event threshold is reached; expire old events and allow a later alert | `internal/monitor/engine_test.go` | Initial `go test ./internal/monitor` failed because `NewEngine` and `Event` were not implemented. | `go test ./...` and `go test -race ./...` passed. |
| Ingest TCP reads and UDP datagrams with source and timestamp metadata; stop on context cancellation | `internal/ingest/server_test.go` | Initial `go test ./internal/ingest` failed because `Listen` was not implemented. | `go test ./...` and `go test -race ./...` passed. |
| Re-arm threshold-one alerts after the rolling window expires | `TestEngineCanAlertAgainAfterWindowExpiresAtThresholdOne` | `go test ./internal/monitor -run TestEngineCanAlertAgainAfterWindowExpiresAtThresholdOne` failed before the alert-state reset fix. | The final unit and race suites passed. |
| Record concurrent events without data races and emit one threshold alert | `TestEngineRecordsConcurrentEventsSafely` | Added as a concurrency-focused regression test after the initial implementation. | `go test -race ./...` passed. |

## Final validation

- `go test ./...` — PASS
- `go test -race ./...` — PASS
- `go test -cover ./...` — PASS; ingest 82.2%, monitor 84.6%. The CLI package has no direct tests.
- `go vet ./...` — PASS
- `docker compose build` — PASS
- Local and container smoke tests received TCP and UDP events; the local run also emitted a threshold alert.

## Known gaps

This MVP does not persist event history, provide a WebSocket dashboard, include a load benchmark, or establish production throughput and latency claims. The current coverage figures do not represent the CLI package.
