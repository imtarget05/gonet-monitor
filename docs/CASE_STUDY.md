# Making Bursty TCP/UDP Ingestion Loss-Accountable

## Problem

TCP is a byte stream, not a message protocol. Treating every socket read as
an event makes event boundaries depend on packetization and can combine or
split application messages unpredictably. A slow journal consumer can also
make an unbounded queue grow or hide events discarded under load.

## Decision

TCP input is newline-delimited and limited to 32 KiB per frame. An oversized
frame is discarded through its delimiter; a nonempty frame left at EOF is
counted as truncated and discarded. UDP remains one datagram per event.

Complete events enter a bounded 1,024-entry queue. When it is full, the newest
event is dropped and counted. TCP connections are capped at 128. Process-local
metrics expose received, enqueued, dropped, processed, active/rejected TCP
connections, and TCP framing errors. Metrics have no peer-address labels and
default to loopback. Optional JSONL history is synced before stdout.

```text
TCP newline frames / UDP datagrams
               |
               v
       bounded 1,024 queue ----> loss/framing counters
               |
               v
     rolling-window evaluator
               |
               +----> optional fsynced JSONL ----> stdout
```

The simpler baseline treated each TCP `Read` as one event and had no way to
distinguish a split frame from two coalesced frames. The new framing tests send
multiple frames in one stream, split a frame across writes, and verify that
oversized and truncated frames are rejected without preventing later valid
frames.

## Measured local evidence

On the local macOS checkout, the reproducible `scripts/smoke_load.py` fixture
sent 5,000 TCP frames and 5,000 UDP datagrams in paced batches. Each event used
a unique byte length within its protocol as a synthetic identity, allowing the
journal to reconcile all 10,000 fixture events rather than only a repeating
size histogram. Received, enqueued and processed counters were all 10,000;
dropped, rejected-connection and framing-error counters were zero. This does
not prove event order: event payloads and true sender sequence IDs are not
persisted. An earlier larger burst observed two UDP datagrams missing before
process reception while the process drop counter remained zero, showing the
boundary of process-local loss accounting. Both outputs are retained in the
raw evidence folder.

The unit, race, vet, build, restart, and paced 10,000-event smoke outputs are
recorded under `docs/evidence/s3-framing/` and summarized in [EVIDENCE.md](EVIDENCE.md).

## Trade-offs and limits

- Newline framing requires senders to terminate TCP messages; the final
  unterminated message is not accepted.
- A bounded in-memory queue can still drop events under sustained overload.
- The local smoke is not a throughput benchmark and does not model network
  loss, sender retries, or kernel UDP drops.
- The JSONL journal is not a durable queue. The rolling alert window is
  reconstructed from complete recent event records on startup, but events
  still in the bounded in-memory queue can be lost at crash.
- An unterminated final record is discarded and truncated before the next
  append. Malformed complete records stop startup rather than being skipped.
- Journal replay preserves append order, not sender or event-time order.
  Concurrent TCP/UDP arrival order is not a sequencing guarantee because
  records have no sender sequence IDs. The alert engine sorts timestamps for
  rolling-window evaluation; this does not prove sender order or exactly-once
  processing.
- Metrics reset on restart and do not provide cross-process aggregation.

No upstream code or dependencies were added. The implementation and tests were
AI-assisted in this session; the repository owner should review the changes.
