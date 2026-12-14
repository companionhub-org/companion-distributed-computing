# v0.5.0 (private research infrastructure candidate)

- Atomic transaction for bounded completion + refill; stale attempt fencing retained.
- Opt-in exact NumPy backend for inventory kernels; scalar reference remains default.
- Three stock capacities, three diffusion scenarios, verified sensitivity program.
- Dashboard contribution endpoint and strict credential config allowlist.
- New benchmark suites, physical and independent deployment protocols; no public access.

# v0.4.1 — Private Cluster Release Candidate
- Private home CLI: init, server, join, leave, admin, hardware info; portable CA/map path resolution.
- Slot validation including Windows executor ceiling, Linux-only opt-in virtual address-space limit per child, stop-marker draining.
- Warm-pool comparison, optional joblib local baseline, per-node task evidence, physical fault recorder, aggregate analysis, private usage ledger and offline node issuance.
- Home protocol, contributor/onboarding drafts, explicit physical and public launch gates. No new remote execution or task kernels. See QUALIFICATION_V041.md for measured evidence.

# Changelog

## v0.3.0 — expert review candidate
- Durable optional request-id deduplication; conflicting replay rejected; explicit retention policy.
- Admission limits for active jobs, stored tasks and nodes; indexed lease expiry/job state; periodic maintenance without clients; indexed existence checks for terminal aggregation.
- Fixed policy added as controlled baseline (same ordering as adaptive, no split); adaptive prefix length solved against estimated prefix cost; smaller worker poll interval and idle backoff.
- Admin/worker/read authorization; TLS mandatory off loopback; bounded HTTP threads and timeouts; JSON validation; local Host checks; client refuses redirects and implicit proxies; security headers.
- Worker invalid-result handling; CLI request id, nonzero failure exit, audit, paginated tasks, prune; SQLite snapshot tool with integrity check and no overwrite.
- Dashboard retry request identity; browser smoke script (blocked in current environment, not validated).
- 16 new automated tests (35 total), 27-run randomized benchmark plus two failure scenarios, 24 virtual-time model cases. Negative performance findings documented. Expert review materials and original v0.2 evidence retained.

## v0.2.0 (historical)
Adaptive splitting, EWMA throughput, priority, cancellation, Monte Carlo, HTTPS, 19 tests. See `evidence/v0.2/` for prior report and results.

## v0.1.0 (historical)
Single coordinator, pull workers, durable leases, prime counting and integral, CLI and dashboard, nine tests.

## v0.4.0 — qualification candidate
- Fixed CLI default; preserve original scheduler modes and SQLite schema migration.
- Per-node credential binding, remote HTTPS enforcement, stricter remote provisioning; shared credentials remain loopback-only.
- Stockout simulation kernel, per-accepted-task CPU/wall timing, admin request/body counters, independent recomputation tool.
- Three-mode benchmark, physical LAN provisioning/runner/protocol. No public deployment, external comparison or independent review claimed.

## 2026-12-12 — private physical qualification addendum (v0.4.1)

Explicitly close the read-only SQLite statistics connection for Windows compatibility. Add two-laptop physical evidence and report: `PHYSICAL_QUALIFICATION_2026-12-12.md`. No kernel or protocol changes. Private preview only.

## v0.4.2 — Performance optimization candidate
- Bounded exchange API batches completed results and immediate refill in one round trip; preserves fencing, leases and backward worker protocol.
- Guided tail splitting; fixed still default. Old adaptive kept unchanged for comparison except common capability filtering/transport.
- Three allowlisted scenario kernels, paired demo, per-node workload statistics, TLS preflight and offline revocation.
- Exact v0.4.1 physical evidence retained; benchmark source comparator and raw local measurements. Linux-only new qualification, not a new physical speed record or user claim.
