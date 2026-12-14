# Architecture and correctness contract

## Boundaries
One coordinator (Python HTTP service), one local SQLite database (WAL), multiple independent worker processes (one process pool per worker), clients (CLI/dashboard/API). Job input is a kernel identifier and numerical range, not executable code. Network is request/response; workers pull. This is centralized coordination with distributed execution, not decentralized consensus.

```mermaid
flowchart TD
  C[CLI / browser] -->|submit / inspect| A[HTTP API and role check]
  W1[Worker / CPU pool] -->|claim / heartbeat / complete| A
  W2[Worker / CPU pool] -->|claim / heartbeat / complete| A
  A --> S[State machine / scheduler]
  S --> D[(SQLite WAL)]
  M[Periodic maintenance] --> S
```

## State machine
Job states: running -> done, failed, cancelled (terminal). Task states: queued -> leased -> done; leased -> queued (retry) or failed (budget exhausted); queued/leased -> cancelled when job terminates. Every claim generates a fresh random attempt token and increments attempts; completion checks task identity, worker identity, attempt token, state and expiry. A repeated accepted completion with the same worker/token returns `duplicate` without re-aggregation. An old attempt returns `stale`. An error submission on final attempt returns `failed`. Cancellation fences in-flight results but does not immediately interrupt a running local CPU process.

Guarantee under single coordinator, healthy SQLite and trusted deterministic workers: **at-least-once execution attempts (while resources and budget permit), at-most-once accepted contribution per persisted range**. Not exactly-once execution, not a guarantee of completion, not protection against malicious or incorrect valid-looking results. No arbitrary side effects should be added to kernels without rethinking this model.

Mutations acquire an RLock and use a SQLite transaction. Splitting writes the new tail and changes the leased prefix in the same transaction. On successful completion the result and job aggregation commit together. A crash before commit can cause re-execution; after commit, duplicate completions are suppressed. Claim responses lost in transit are recovered by lease expiration. Submission replay is optional using a durable unique request ID, scoped globally to this coordinator. Idempotency survives restart until retention deletion. Heartbeats extend only matching currently leased attempts. Maintenance runs during server idle periods, and state requests also expire leases.

## Invariants for review
- For every job, sorted task intervals are disjoint and exactly cover [0, size); a split never modifies an attempted task or expands the total input.
- Each task belongs to exactly one job. A leased task has worker, token and deadline; it occupies one slot. Claims cannot exceed advertised remaining slots. Registering a smaller slot count can temporarily leave existing leases above that count; it prevents new claims, not existing work.
- No completed result is counted more than once; terminal jobs have no queued/leased tasks. Done jobs contain only completed tasks and a stored aggregate.
- `audit()` checks SQLite integrity, foreign keys, range coverage, lease fields and terminal conditions. It does not re-execute kernels or prove correctness; it assumes structurally readable JSON, and does not check all possible corruption. `tasks` provides paginated evidence (no fencing tokens).

## Scheduling policies
FIFO: oldest job / original sequence, ignores priority. Fixed: priority descending, least recently dispatched equal-priority job, retries before untouched tasks, estimated cost descending. Adaptive: same as fixed, plus splits untouched ranges using per-node/per-kernel EWMA of observed cost/lease-to-completion time. Rate update = .7 old + .3 observed. Initial observation stored directly; minimum two samples. If cost exceeds 1.5 * observed rate * target, find a prefix by binary search against estimated cost target, bounded below by one quarter of original chunk (and remaining length), and by per-job/global task caps. Remainder goes back to the queue. Estimates use length for integral/Monte Carlo and length * sqrt(range midpoint) for trial-division prime count. This is a heuristic, not a complexity bound. Rates include startup, polling and communication; simultaneous slots share one node estimate. Strict priorities may starve low-priority jobs. Adaptive fragmentation cannot merge ranges and may hurt makespan. No locality, GPU, memory-aware placement, workload prediction, or admission fairness.

## Kernels and reproducibility
- Prime counting: exact integer number of primes in [0,size), intentionally CPU-bound reference trial division (not fastest available prime-count algorithm). Sum integer contributions.
- Integral: midpoint quadrature of 4/(1+x²) on [0,1]. `math.fsum` aggregation; split-dependent rounding possible. Error and tolerance must be documented separately.
- Monte Carlo: deterministic index-derived 64-bit mixing maps each index to two 53-bit coordinates. Count points in quarter unit circle and multiply by 4/size. Integer hit count invariant across split order and workers; not cryptographic randomness.

## Persistence and recovery
Tables: jobs (including request ID), tasks (args, lease, state, attempt, result), nodes (metadata, last seen), rates (per node/kernel), events (bounded latest 1000). Indices support expiry, job/state and task/worker queries. A single local database is the authority; it is not replicated. WAL backup utility uses SQLite backup API; restore must not share live database or stale WAL. Wall-clock time is persistent across restart but clock jumps can shorten or extend leases; maintenance interval is best effort, not real-time. A coordinator outage pauses scheduling; an existing coordinator restart can recover persisted state, but no automatic failover exists. Backup may lag latest changes; restore can re-execute work or lose changes after backup. Schema migration is additive from v0.1/v0.2. Use one coordinator per DB; concurrent independent coordinators are unsupported and not prevented by an OS lock.

## Resource and scaling constraints
Default 100 active jobs, 100,000 stored tasks, 1,000 nodes; per-job 10,000 tasks; range max 100M; chunk max 2M; slots max 128. One state lock and database serialize mutations; status and audit can block work. HTTP concurrency capped (default 64); no persistence or backpressure across cluster boundaries. Limits bound some resource consumption, not all CPU, disk or network usage. Status returns latest 50 jobs and 200 nodes; task pages max 200. Event log is lossy/limited; no permanent external telemetry service.

## v0.4 qualification addendum
Historical architecture above describes v0.3 unless superseded. CLI default fixed; State constructor default adaptive retained for API/test compatibility. Individual pre-provisioned token mapping binds worker identity at transport; non-loopback requires it. CPU timing recorded per accepted task (`cpu_seconds`, `completed_at`) with additive migration; worker metrics are self-reported, not trusted security proof. Admin-only route counters measure JSON body bytes and requests since server start; not network wire traffic. New stockout kernel is independent bounded integer trials; aggregate is stockout count / trial count. Full local verification is post-hoc. No new discovery, isolation, replication or HA. See current SECURITY and LAN_PROTOCOL.

## v0.4.2 delta (additive)
`exchange` performs a bounded set of fenced completions, then claims free slots. Each completion uses the existing SQLite transaction and retry logic; no atomic claim+completion batch guarantee. Worker completes the round-trip immediately when any result is ready instead of waiting for the next claim poll. Heartbeats remain separate. Legacy register/claim/complete remain for compatibility. Node capabilities filter queue selection by allowlisted kernel name. Schema migration adds nullable `nodes.kernels`. Guided scheduler reuses existing cost estimates and only attempts a split near the tail (fewer queued parts than eligible slots), with min one-second target and min residual part; default fixed retained. No change to trust boundary or single-coordinator durability.
