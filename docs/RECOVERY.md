# Local journal recovery runbook

This runbook covers the optional local JSONL history only. It is not a
durable-queue, exactly-once, or production disaster-recovery procedure.

## Start and inspect

Keep the journal in a private directory (`0700`) and the file at `0600`.
Use one writer. Bind listeners to loopback for a local drill:

```sh
umask 077
mkdir -p ./var
chmod 700 ./var
go build -o /tmp/gonet-monitor ./cmd/gonet-monitor
/tmp/gonet-monitor \
  -tcp 127.0.0.1:9000 -udp 127.0.0.1:9001 \
  -metrics 127.0.0.1:9100 -window 30s -threshold 2 \
  -history ./var/events.jsonl
```

While the process runs, `GET http://127.0.0.1:9100/healthz` reports liveness
only. It does not verify journal permissions, free disk space, recent replay,
or that events are not being dropped.

## Orderly stop and restart

Send SIGINT (Ctrl+C) or SIGTERM and wait for the process to exit. The listeners
stop and queued events are drained on orderly shutdown when journal writes
succeed. Restart with the same arguments and journal path. Startup replays complete `event` records newer than the configured rolling-
window cutoff before opening listeners; this rebuilds in-memory alert state.

An unterminated final JSONL record is ignored during replay and removed by the
next journal open before new appends. A malformed newline-terminated record
causes startup to fail; preserve the file and investigate rather than deleting
or silently skipping records.

## Failure boundaries

- Each journal record is appended and `fsync` is called before the same record
  is written to stdout. Append, sync, or output failures stop processing and
  surface an error; no success/acknowledgment is promised to a sender.
- The 1,024-entry ingress queue is memory-only. When full, newest events are
  dropped and counted; process crash can lose queued or not-yet-journaled
  events. The journal cannot replay an event that was never written.
- `GET /healthz` is process liveness, not a durability or queue-drain signal.
  Metrics are process-local and reset after restart.
- Replay preserves journal append/consumer order. Concurrent TCP/UDP senders
  have no common sender-order guarantee; event records contain no sequence ID.
  The alert engine orders timestamps for its rolling-window calculation, but
  journal/metrics output is not a sender-order proof. The local reconciliation
  smoke proves record counts/identities, not sender order.
- Keep the journal single-writer and do not rotate or edit it while GoNet is
  running. There is no retention or automatic rotation policy; manage storage
  externally while stopped and protect the file because it contains peer
  addresses, byte counts, timestamps, and alerts.

## Existing local restart check

After building the binary, `python3 scripts/smoke_history.py
/tmp/gonet-monitor` runs an isolated loopback TCP/UDP restart exercise with a
temporary journal. It checks append/stdout matching and replayed alert state.
It is a local integration smoke, not a network or production recovery test.
