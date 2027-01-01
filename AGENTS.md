# Repository contribution guidance

- Keep the monitor a local TCP/UDP ingestion lab; do not imply host packet inspection or production monitoring.
- Keep ingress queues bounded. Every received, enqueued, dropped, processed, rejected-connection, and framing-error counter must have a documented meaning and a focused test.
- TCP uses newline-delimited frames capped at 32 KiB; preserve bounded parsing and recovery after malformed frames.
- Do not expose payloads or unbounded metric labels. Metrics default to loopback; explicitly document when users bind elsewhere.
- The JSONL journal is optional, local, private, append-only, and fsynced per record. Surface write/sync errors; do not call it a durable broker or claim in-memory queue recovery.
- Run `go test ./...`, `go test -race ./...`, `go vet ./...`, and `go build ./...` after Go changes. Run `python3 scripts/smoke_history.py <built-binary>` for journal restart changes.
- Run `python3 scripts/smoke_load.py <built-binary>` to reconcile the synthetic 10,000-event local workload; do not turn it into a throughput or network reliability claim.
- Keep load claims tied to a reproducible local fixture and raw results. No paid infrastructure or public exposure without separate approval.
- Preserve the source repository's license and attribution. Do not add dependencies without a concrete requirement and verified license.
