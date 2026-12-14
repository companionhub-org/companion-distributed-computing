# HTTP API contract (v0.3.0)

Base URL `http://127.0.0.1:8765` locally or authenticated HTTPS origin remotely. JSON POST, `Content-Type: application/json`, `Authorization: Bearer TOKEN` when configured. Maximum body 65,536 bytes. HTTP 200 on application-level success (including stale/duplicate completions); 400 malformed or limit; 401 missing/invalid credential; 403 wrong role; 404 unknown route; 415 wrong content type/transfer encoding. Connections may close at saturation; no promised delivery. API is experimental, no stable compatibility guarantee beyond the documented migration. IDs/tokens are strings; tokens are secrets.

| Method and route | Minimum role | Request | Response |
|---|---|---|---|
| GET `/` | public | none | dashboard HTML |
| GET `/api/status?job=ID` | read | optional job filter | jobs, nodes, events, lease/policy/target |
| GET `/api/tasks?job=ID&offset=0&limit=100` | read | job required, limit 1–200 | job, offset, limit, total, tasks (without attempt tokens) |
| GET `/api/audit` | admin | none | ok, errors, jobs |
| POST `/api/submit` | admin | kind, size, chunk, optional priority, request_id | job |
| POST `/api/cancel` | admin | job | state |
| POST `/api/prune` | admin | before (Unix epoch seconds, at least one lease old) | jobs/nodes deleted |
| POST `/api/register` | worker | node, name, slots, cpus, memory_mb | lease_seconds, policy, target_seconds |
| POST `/api/claim` | worker | node, count (0–128) | tasks [{id,kind,args,token}] |
| POST `/api/heartbeat` | worker | node, active [{id,token}] (≤128) | renewed task IDs |
| POST `/api/complete` | worker | node, task_id, token, result OR error | status: accepted, duplicate, stale, retry, failed |

Admin can access all routes. If role tokens are absent, use admin credentials; if no admin token in loopback-only demo, routes are unauthenticated. Invalid result values return 400 without accepting the contribution. A completion error should be a bounded string; the server truncates to 200 chars. Task args: `{start,end,size}` with integer bounds 0 ≤ start < end ≤ size. `primes` and `montecarlo` results are integer counts for that task; `integral` is a finite partial integral. Job Monte Carlo aggregation converts total hits to pi estimate. Job progress is completed input items / total size, not time estimate. Status only returns recent 50 jobs and 200 nodes except explicit job lookup; pages may change while a job is being split.

Submission example:

```json
{"kind":"primes","size":1000000,"chunk":100000,"priority":0,"request_id":"review-run-001"}
```

`request_id` optional, 1–128 characters; same key + identical logical parameters returns original job ID, different parameters rejected. After pruning, reuse creates a new job. In case of a timeout, retry with same ID. Claims are not idempotent; if response is lost, lease expires and tasks can be reassigned. Retrying completion with the same attempt token suppresses duplicate acceptance. Heartbeat can renew an attempt even while its result is waiting to be delivered. Clock and resource failures may exhaust retries.

## v0.4 changes (supersede historical role/deployment details above)
`stockout` is accepted by submit; worker result integer count, job result fraction. `/api/complete` optionally accepts `cpu_seconds` (finite 0..86400); `/api/tasks` adds `cpu_seconds`, `started`, `completed_at`. `GET /api/metrics` admin-only: per known route requests, request_body_bytes, response_body_bytes, errors; counters reset on restart, count successful response writes (including error statuses) and exclude headers/TLS. Non-loopback requires node token map; each worker request's `node` must match token; admin has no worker permission in individual mode. Legacy loopback mode only. CLI `metrics`, `worker --node-id`, `server --node-tokens-file` added. See LAN_PROTOCOL for actual commands.

## v0.4.2 protocol addition
`POST /api/register` optionally takes `kernels` (nonempty unique list of allowlisted names); absent means legacy four kernels. Response includes `exchange_v1: true`. Old workers retain claim/complete. New `POST /api/exchange` accepts `{"node":"worker01","completions":[{"task_id":"...","token":"...","result":10,"cpu_seconds":0.1}],"count":1}` and returns `{"statuses":["accepted"],"tasks":[...]}`. `count` is bounded by free registered leases; use zero for draining. Each result follows the existing state machine. Bad result becomes retry/failure; malformed envelope rejected before changes. No atomic batch claim guarantee; lost response can lead to lease expiry. Worker authentication and node binding apply. Metrics include exchange. `guided` policy tail-splits only never-attempted oversized pieces with measured rate, fewer queued pieces than eligible online slots, minimum 1-second target and minimum remainder. Experimental, not default. New kernels documented in WORKLOADS_V042.md.

## v0.5.0
Exchange uses one transaction for completion/refill; rollback on unexpected failure. Wire format unchanged. New capabilities `stockout_mid`, `diffusion_seeded`; old workers remain fenced from unsupported jobs. `GET /api/contributions` (admin/read; worker denied) returns `rows` of `node_id,kind,parts,items,cpu_seconds` and scope note, derived from retained accepted tasks (including partially finished jobs). This is not independently verified compute or adoption.
