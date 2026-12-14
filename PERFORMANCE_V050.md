# Companion Distributed Computing v0.5.0 — final performance and research infrastructure

**2026-12-12 | Private engineering candidate | Core feature freeze recommended**

## Decision and evidence boundary

Preserve the v0.4.2 pull-based coordinator, worker pool, TLS, per-node credentials, fixed default, guided/adaptive comparison and lease fencing. New changes: atomic bounded exchange transaction, optional exact integer NumPy acceleration of stockout kernels, two additional fixed kernels, six-scenario sensitivity program, retained per-node contribution API/dashboard, strict credential config environment allowlist. No remote executable code, public endpoint, arbitrary parameter scripting, or telemetry. New performance and integration experiments are on one Linux host; v0.4.1 is the only operator-attested physical version. No third physical node, independent user, contributor or external deployment established.

## Historical physical evidence (unchanged v0.4.1)

M1 MacBook Air (4 slots) + Windows HP i3-1115G4 (2 slots), private Wi-Fi TLS. 65.7M simulated 30-day inventory periods including warmups, repetitions and fault jobs; 55 completed jobs, 1,979 accepted parts, 814.607735 accepted-task CPU seconds. Single measured long trial per configuration: 10M periods, fixed 23.597992 s, M1 serial 96.868786 s, M1 four-process 32.440931 s; 4.105x vs serial, 1.375x vs local pool, 423,765 periods/s. Adaptive 33.106368 s with 294 parts vs 100 fixed (40.29% longer); observed association, not a controlled causal claim. Worker disconnect and coordinator restart completed 40/40 parts each with 2 and 6 retries; operator attestation/harness candidate pass, not independent physical attestation. v0.4.2 laboratory exchange improvement (100k integral): 7.24x vs v0.4.1 fixed, 60.3% fewer worker requests; not bandwidth reduction. All negative cases and old physical raw data retained in private archive; exact previous private/source ZIP preserved. See prior reports for qualifications.

## v0.5.0 experimental method

Linux x86_64, Python 3.13.5, NumPy 2.3.5, 5 available logical CPUs, cgroup 4 CPU-equivalent quota, reported RAM 5947 MiB. Shared container, not dedicated hardware. Compare exact v0.4.2 source with new source. Same partition, deterministic integer operations, exact scalar per-part reference recomputation outside compute time, cached references. Warm pools and workers, one warmup and 3 timed trials per configuration, randomized mode order seed 8731; not independently randomized within each mode block. Main was accidentally executed twice with the same profile and seed when invoking the intended scale command; preserve both runs as `main` and `main-repeat`, do not pool or cherry-pick; actual scale run uses correct explicit profile. Main and repeat each 39 timed + 13 warmups; scale 21 timed + 7 warmups; **99 timed + 33 warmups** in total, all recorded correct, no benchmark retries. Main started before auxiliary changes to dashboard and credential loader; these do not alter timed inventory or coordinator exchange algorithm. Control experiment 30 timed direct-state trials, five per mode/slot configuration; no network or compute throughput inference. All data in `evidence/v0.5.0/`. No current external distributed framework performance comparison. Warm optimized local baselines explicitly included. Body-byte metric excludes HTTP headers/TLS; status RTT includes server work; CPU fraction accepted child CPU / available slot-wall time, not host total. Startup and verification excluded from timed compute; full validation measured separately below.

## Main: 300k stockout periods, 25k chunks

| Mode | Main median s | Repeat median s | Main throughput periods/s |
|---|---:|---:|---:|
| Scalar serial | 3.67237 | 3.55274 | 81,691 |
| Warm scalar pool, 2 | 2.07487 | 2.06236 | 144,588 |
| v0.4.2 fixed, 2 | 2.50577 | 2.38428 | 119,723 |
| v0.5.0 fixed, 2 | 2.27003 | 2.27023 | 132,157 |
| v0.5.0 guided, 2 | 2.21745 | 2.44899 | 135,290 |
| NumPy serial | 0.04997 | 0.05385 | 6,003,464 |
| NumPy pool, 2 | 0.02832 | 0.02814 | 10,592,074 |
| NumPy cluster fixed, 2 | 0.29161 | 0.29960 | 1,028,757 |

Exact result 0.48767333333333335 across all. Main vector cluster 8.59x vs old scalar cluster; repeat 7.96x. This is chiefly numerical implementation acceleration, not distributed scaling. New scalar fixed 1.10x and 1.05x vs old; no general speedup claim. Vector pool is about 10.3x faster than vector cluster in main. Worker requests old/new scalar both median 14, vector 9; main scalar cluster CPU fraction 87.1%, vector 8.9% due to short tasks and control overhead. Integral 100k/1k: old/new fixed 0.37442/0.37305 s first run, 0.42973/0.37513 s repeat; optimized cluster still much slower than ~0.012 s local. Guided did not reliably outperform fixed; no new automatic merge, no policy superiority claim. Retain fixed as default, use larger chunks and fewer jobs for low-cost kernels.

### Scale: 2M stockout periods, 100k chunks, optimized same backend

| Mode | Median s | Throughput periods/s | Accepted CPU/slot-time |
|---|---:|---:|---:|
| Vector serial | 0.32547 | 6,145,023 | 100.0% |
| Vector pool 2 | 0.17448 | 11,462,815 | 95.6% |
| Vector pool 4 | 0.09695 | 20,629,466 | 90.3% |
| Vector fixed 1 | 0.60591 | 3,300,794 | 52.9% |
| Vector fixed 2 | 0.49996 | 4,000,305 | 35.3% |
| Vector fixed 4 | 0.35370 | 5,654,445 | 26.3% |
| Vector guided 4 | 0.38859 | 5,146,842 | 23.6% |

Cluster 4 vs 1: 1.71x, 42.8% relative efficiency; 4-slot cluster slower than optimized serial and ~3.65x slower than optimized 4-slot pool. Fixed 4 median 21 worker requests and 7,467 JSON body bytes. Low compute time means poll/transport/persistence dominate; new backend raises break-even workload size. This scale experiment uses local processes only. For physical clusters run larger coarse workloads against **same backend** on M1 pool, HP and both together. No physical extrapolation.

## Transaction optimization: controlled state-only experiment

1,000 precomputed correct prime results, same job/lease state machine, fresh on-disk SQLite, trace callback counting COMMIT, no network, no actual timed compute. Five trials each. All complete and audit succeeds.

| Batch slots | Old commits | New commits | Old median s | New median s |
|---|---:|---:|---:|---:|
| 1 | 2001 | 1001 | 1.16938 | 0.92736 |
| 8 | 1126 | 126 | 0.96775 | 0.57212 |
| 32 | 1033 | 33 | 0.74180 | 0.53695 |

8 slots: 88.8% fewer COMMIT statements, 40.9% lower coordinator wall time. 32 slots: 96.8% fewer COMMITs, 27.6% lower wall time. COMMIT count is not disk fsync count. Atomic commit/refill preserves transaction durability, stale fencing and retry; injected claim failure rolls back accepted completions. Lost response after commit still may leave unknown leases. No exactly-once computation, global scheduler optimization, or high availability claim.

## Research program and verification cost

One Linux host with three worker processes over loopback HTTP; six scenarios, 20,000 deterministic trials each, four parts each. Every part fully recomputed using scalar reference; database audit passes. Synthetic, not empirical data, real business forecast or human behavior conclusion. Existing v0.4.2 built-in ABM extended; external Information Diffusion C++ model source unavailable, no actual integration claim. Risk (300,315,330 units) = 48.695%, 18.595%, 3.980%. Lowest tested capacity meeting <=10% synthetic risk =330. Diffusion threshold 2 =98.07375%, threshold 3 =32.12156%, extra seeds at threshold 2 =99.999375%. Absolute effects 65.95219 and 1.925625 percentage points. Graph/seed/threshold assumptions determine outcomes. Per-scenario verification wall time ~0.045–0.248 s, separate from job time; full scalar verification can exceed accelerated computation. Do not disable correctness to inflate performance. Keep full verification for publication; numerical backend uses same integer logic and no claim of Byzantine tolerance. No new online replication/sampling guarantees. Research raw output includes task rows and verified counts.

## Reliability and usability

**66/66 regression tests passed** (58 previous + 8 new; tests on Linux with NumPy installed). Includes atomic rollback, exact vector vs scalar on varied ranges, partition invariance, independent seeded ABM reference, capacity dominance, config environment injection rejection, contribution roles/dashboard HTTP. TLS local integration with three separate workers: TLS 1.3, cross-node auth denied, drain/rejoin, forced worker kill (one retry, 3.743 s from kill completion to observed job done, includes polling not downtime), coordinator restart same DB (two retries, verified). Old/new mixed-version prime workload both directions, 1,229 result, 10 parts, no retries. No extra physical devices. Dashboard serves HTTP and JavaScript syntax passed; full Playwright browser navigation blocked by environment administrator, no browser UI PASS. Optional NumPy backend not tested on physical M1/HP, old compatibility tested only for legacy prime jobs. Windows/macOS limits remain conditional; Linux memory cap per child only. No hard cross-platform CPU-percent/memory or sandbox. No public network, independent security audit, independent user installation, external researchers or contributors established.

## Final release decision

**Ready for controlled private pilot after physical requalification; not public production or general distributed-performance superiority.** Freeze core features. Use v0.4.2/v0.5.0 scalar baseline and optimized local baseline when testing actual M1/HP; compare fixed/guided, then independent participant, then 5–15 approved devices. Public site can present historical and lab results separately; source publication requires license/authorship and security review. Report personal contributions accurately and follow applicable disclosure requirements. No code published or access granted.
