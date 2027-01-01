# Interview notes: loss-accountable network ingestion

1. **Why bound the queue?** A slow consumer must not turn a burst into unbounded memory or blocked producer growth.
2. **What happens when full?** The newest event is dropped and counted. `received = enqueued + dropped` is expected after a quiescent snapshot, while `processed` can lag during work.
3. **What does the journal guarantee?** Each successfully written record is appended and synced before stdout. It does not persist the in-memory queue or restore alert-window state.
4. **How is recovery verified?** The local smoke harness sends TCP and UDP events, checks journal and stdout, terminates the process, restarts against the same file, and checks append behavior.
5. **What remains unproven?** High-volume loss rates, kernel UDP drops, exactly-once delivery, alert-state recovery, and production observability.
6. **How do metrics stay bounded and safer?** Counters have no peer-address labels and the metrics listener defaults to loopback.

Run the local checks from the repository root: `go test ./...`, `go test -race ./...`, `go vet ./...`, `go build ./...`, then `python3 scripts/smoke_history.py /path/to/gonet-monitor`.
