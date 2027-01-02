# Interview notes: loss-accountable network ingestion

1. **Why frame TCP?** TCP preserves byte order, not application-message
   boundaries. Newline framing makes one complete frame one event and behaves
   consistently when reads split or coalesce writes.
2. **How is resource use bounded?** Frames are limited to 32 KiB, active TCP
   connections to 128, and queued events to 1,024. Full queues drop newest and
   increment a counter.
3. **What does the 10,000-event result prove?** A paced localhost fixture
   assigned each TCP and UDP event a unique size identity, then reconciled all
   10,000 identities against the journal; received/enqueued/processed were
   10,000 and process drops, connection rejects, and framing errors were zero.
   It does not prove event ordering or non-local network delivery. A higher
   burst variant lost two datagrams before process reception, which the
   process-local counters cannot observe.
4. **What does the journal guarantee?** Each successfully written record is
   appended and synced before stdout; replay rebuilds alert-window state from
   complete recent event records. It does not persist the in-memory queue.
   Partial trailing records are truncated before the next append.
5. **How is restart tested?** `scripts/smoke_history.py` checks local TCP/UDP
   events, alert output, journal/stdout parity, and append behavior after a
   process restart.
6. **What remains unproven?** Sustained overload behavior, kernel UDP drops,
   sender ordering, exactly-once delivery, and production observability.
   An offline unit test covers rolling-window correctness for out-of-order
   timestamps, not ordering under concurrent real senders.

Run the local checks from the repository root: `go test ./...`,
`go test -race ./...`, `go vet ./...`, `go build -o /tmp/gonet-monitor
./cmd/gonet-monitor`, `python3 scripts/smoke_history.py /tmp/gonet-monitor`,
and `python3 scripts/smoke_load.py /tmp/gonet-monitor`.
