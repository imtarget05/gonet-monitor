# Repository contribution guidance

- Keep the monitor a local TCP/UDP ingestion lab; do not imply host packet inspection or production monitoring.
- Keep ingress queues bounded. Every accepted, enqueued, dropped, processed, and rejected-connection counter must have a documented meaning and a focused test.
- Do not expose payloads or unbounded metric labels. Metrics default to loopback; explicitly document when users bind elsewhere.
- The JSONL journal is optional, local, private, append-only, and fsynced per record. Surface write/sync errors; do not call it a durable broker or claim in-memory queue recovery.
- Run `go test ./...`, `go test -race ./...`, `go vet ./...`, and `go build ./...` after Go changes. Run `python3 scripts/smoke_history.py <built-binary>` for journal restart changes.
- Keep load claims tied to a reproducible local fixture and raw results. No paid infrastructure or public exposure without separate approval.
- Preserve the source repository's license and attribution. Do not add dependencies without a concrete requirement and verified license.
