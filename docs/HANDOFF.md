# Handoff — gonet-monitor ingestion reliability

- Repository: https://github.com/imtarget05/gonet-monitor
- Current source HEAD: `845881146c3a41376f7050ec31988ee31fb8db31`
- Base SHA: `460b573ebc1ef813e941a5e0b8a9e2c6c85f717b`
- Branch: `feat/durable-journal-recovery`
- S1 handoff HEAD before integration: `b7169890983669fa31cceca7a48032e3e54e3b07`
- S3 verified implementation/evidence commit: `456fe382ada41fc9cebbdd73cab1bc0a6503b441`
- Restart replay and health integration commits: `53d848f`, `bc010d1`, `8c02495`, `4d7ae99`, `46e4912`
- Worktree after integration: feature branch only; no PR/merge/deploy.
- S1 handoff was uncommitted: TCP framing/metrics/tests plus refreshed README/case study/interview/handoff and load script. S3 checked `git status`, base, and HEAD before reviewing; no worktree changes were reset or overwritten.
- S3 reviewed and retained the diff; `scripts/smoke_load.py` now uses unique size identities and checks all process counters. Worktree includes the handoff plus raw verification output under `docs/evidence/s3-framing/`.
- Verification: `go test -count=1 ./...`, `go test -race -count=1 ./...`, `go vet ./...`, `go build -o /tmp/gonet-monitor-s3-final-20270101 ./cmd/gonet-monitor`, `python3 scripts/smoke_history.py /tmp/gonet-monitor-s3-final-20270101`, and `python3 scripts/smoke_load.py /tmp/gonet-monitor-s3-final-20270101` all exited successfully. Raw outputs are under `docs/evidence/s3-framing/`.
- Load evidence: exactly 10,000 paced localhost events (5,000 TCP, 5,000 UDP) with unique protocol/size identities; journal and received/enqueued/processed counters reconciled to 10,000; drops, rejections and framing errors were zero. A faster burst trial observed 5,998/6,000 at the processing checkpoint with no process drops, evidencing UDP loss before reception. Raw pass/fail logs are retained.
- GitHub work: no PR created. Existing base branch was `main`; no issue/PR conflict was observed for this slice.
- Dependencies and attribution: no dependency added. The checkout has no root `LICENSE`; verify redistribution rights before publication.
- AI assistance: source, tests, and evidence were AI-assisted; owner review remains required.
- Limitations: no sequence IDs are persisted, so the load fixture does not establish order or exactly-once semantics; UDP kernel loss is outside the process counters; the journal is not a durable queue.
- Recovery: `GET /healthz` on the metrics listener reports process liveness. The restart smoke replays complete event records within the configured window; startup ignores a partial final record and the writer now truncates it before appending.
- Current owner action: resolve license/provenance before publication. No PR exists and none was created. The checkout has no root `LICENSE`.

## Current local recovery follow-up

- Exact starting HEAD for this follow-up: `845881146c3a41376f7050ec31988ee31fb8db31`; worktree was clean before edits.
- The S3 task input reports CI green at that exact SHA. No GoNet GitHub/Actions query was made in this follow-up.
- The older `docs/evidence/s3-current-head/verification.txt` and `smoke.txt` identify source SHA `adaec306d748a7b61f80cf58aa850226ca0591f1`; they are historical local logs, not exact-8458811 verification.
- Added a deterministic journal regression for restart after an unterminated final append. Before the fix, reopening and appending after a partial tail produced a malformed concatenated line and `ReadEvents` failed with `decode journal record: unexpected end of JSON input`. RED and GREEN output are recorded in `docs/evidence/s3-current-head/recovery-tail-red.txt` and `recovery-tail-test.txt`.
- Added an offline rolling-window regression for event timestamps arriving +30s, +0s, +70s with a 60s window. Before the fix it falsely alerted at +70s because the expired event remained behind a later timestamp. The engine now maintains a high-water timestamp, prunes against it, and inserts late in-window timestamps in sorted order. RED/GREEN logs are `rolling-window-red.txt` and `rolling-window-test.txt`.
- `journal.Open` now truncates only the unterminated tail after checking regular-file type and restrictive permissions, syncs the repair, and then resumes appending. Complete malformed records remain fail-closed.
- Added `docs/RECOVERY.md` covering orderly stop/restart, health semantics, journal ordering, bounded memory loss, failure behavior, and rotation limits. Corrected prior docs that incorrectly said alert-window state was not restored.
- The journal preserves append/consumer order; this is not sender ordering across concurrent TCP/UDP sources. The alert engine now evaluates timestamps in sorted order for its rolling window, covered by an offline regression. The current change does not add sequence IDs, queue persistence, or exactly-once claims.
- License/provenance check: `git ls-tree -r HEAD` has no root `LICENSE` or `NOTICE`. `ORIGINAL_CONTRIBUTIONS.md` records this branch's implementation/tests as AI-assisted and awaiting owner review; it is not a license or ownership grant. The origin URL identifies a GitHub repository, not licensing or ownership evidence.
- Diff scope: `internal/journal/journal.go`, `internal/journal/journal_test.go`, `internal/monitor/engine.go`, `internal/monitor/engine_test.go`, README and recovery/case-study/interview/evidence/handoff docs; no new dependency.
- Focused validation: `go test -count=1 -v ./internal/journal` passed 8/8; `go test -count=1 -v ./internal/monitor` passed 6/6. Raw outputs and test-first failures are under `docs/evidence/s3-current-head/`. No standalone build, race run, full repository suite, smoke, network service, dependency install, or external account was used for this follow-up.
- SHA-256 fingerprints: `recovery-tail-red.txt` `e010b94310a377ff7d3f6cc91d25a4c60cb2a324a705a7ee6caae3f4b08fda23`; `recovery-tail-test.txt` `459e3ae99ac78f8d87749e4105e7fa4fbac802187f8079f08b28ab8fbfdd22e3`; `rolling-window-red.txt` `2b3ee4b629208db4d0d5f52300cdbf5d4f6dcbb4ba8ea4f719516f8bb4ff1080`; `rolling-window-test.txt` `9414a8a62b38a29acbf6fcba12bccb84ae5248c000e38c2bcb0b53042ea9965e`.
