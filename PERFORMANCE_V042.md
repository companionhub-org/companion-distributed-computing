# Companion Distributed Computing v0.4.2 — Performance optimization and network expansion

**12 December 2026 | Private engineering candidate | Physical v0.4.2 requalification pending**

## Executive decision
Keep fixed scheduling as default, enable bounded exchange transport for updated workers, retain old adaptive for reproduction and guided as an experimental tail heuristic. Do not claim faster physical performance before new MacBook/HP measurements. Freeze core expansion after this optimization cycle; focus on independent private-cluster use, practical verified workloads, safety and measurement. The strongest physical result is still from v0.4.1, not v0.4.2.

## 1. Historical physical evidence (v0.4.1)
Source: original `PHYSICAL_QUALIFICATION_2026-12-12.md`, `evidence/physical-2026-12-12/`, plus unchanged original archive in `baselines/`. Two operator-attested physical laptops: M1 Air (macOS 15.5 ARM64, Python 3.11.7, four slots), HP i3-1115G4 (Windows 11 x64, Python 3.13.17, two slots). Trusted private Wi-Fi, TLS, distinct node credentials. 65.7M completed simulated 30-day stockout periods including repeated indices and warmups, 55 completed jobs, 1,979 accepted task parts, 814.607735 CPU seconds accepted tasks. No opt-in users, independently verified installations or contributors established. The archive records a Windows SQLite connection-closure fix; this cycle started from that patched physical archive.

| 10M stockout periods (100k chunks) | Measured wall s | Relative to M1 serial |
|---|---:|---:|
| M1 sequential | 96.868786 | 1.00× |
| M1 four-process local | 32.440931 | 2.99× |
| Two computers, six slots, fixed | 23.597992 | 4.105× |
| Two computers, six slots, adaptive | 33.106368 | 2.926× |

Fixed throughput 423,765 periods/s and 1.375× vs M1 four-process pool. One measured long trial and one warmup each, nonrandomized; no universal or peak-local comparison. Small cases in the original evidence were slower than M1 multiprocessing. Worker network disconnect and coordinator restart completed 40/40 parts each, with 2 and 6 retries respectively; server job elapsed 26.614033 and 38.826757 seconds (not downtime); result 0.4886231. Original harness physical_pass false preserved; operator reported physical actions and traces show disconnect/recovery, not independent verification. No additional physical experiments in this cycle.

### Why old adaptive was worse on the long job

| Observed raw fields | Fixed | Adaptive |
|---|---:|---:|
| Completed parts | 100 | 294 |
| Claim requests | 97 | 267 |
| Complete requests | 100 | 294 |
| Worker HTTP JSON body bytes | 41,827 | 114,553 |
| Accepted CPU / slot wall time | 86.13% | 77.09% |
| HP share of items | 24% | 14.289% |
| M1 share of items | 76% | 85.711% |

Adaptive was 40.29% longer, with 2.94× parts and 2.74× worker body bytes. Code investigation: original adaptive splits fresh oversized parts when rate estimate predicts >1.5× 0.5s target; floor chunk/4, no merging; estimates use wall-clock lease-to-completion (compute+RPC+queues), not pure CPU. Repeated splits can inflate control-plane/SQLite work; smaller HP parts and throughput shift may increase idle time. Fixed pull scheduling already balances by completion speed. Observed association plus mechanism, not a controlled causal decomposition of the physical run. CPU fraction is not total CPU utilization. No causal claim regarding Wi-Fi, thermals or OS.

## 2. Implementation changes
- Exchange combines ready completions and refill in one RPC; batching reduces requests and removes waiting for next scheduled claim upon completion. Individual transaction durability and tokens retained. A lost response may leave unknown new leases until expiration; stale/duplicate completions fenced. No atomic batch/claim or exactly-once execution claim. Heartbeats separate, existing HTTP/TLS/auth preserved.
- Guided is optional: split only never-attempted oversized tail when queued parts fewer than eligible online slots; at least two historical rate samples, min target 1 second, bound split remainder and global limits. Original adaptive and fixed retained. Still no global optimum scheduler or calibration for nonlinear workloads.
- Kernel capability registration excludes legacy workers from unsupported new jobs; old workers register legacy kernels; new workers fall back on old coordinator. No arbitrary user-provided code or dynamic kernel upload. New workloads have exact per-part integer results; independent list reference for ABM, partition-invariance and dominance checks. Existing physical database migration additive; restore prior backup for rollback.
- TLS preflight, offline invite/revoke, per-node accepted contribution stats, voluntary user accounting. No hard CPU % or cross-platform total memory cap, no public compute endpoint, no hidden telemetry.

## 3. New lab experimental method
One Linux x86_64 host, Python 3.13.5, 5 visible logical CPUs, cgroup quota 4 CPU-equivalents, reported RAM 5947 MiB; AMD EPYC 9V74 reported by lscpu after runs. Not dedicated hardware. All timings below from single-host loopback HTTP (not TLS); separate persistent worker processes and warmed spawn-based multiprocessing pools; one or two worker nodes depending on slot count. Local execution and cluster use same deterministic data, per-part recomputation cached outside timing, no failed or retried trials accepted. Seed 8731, mode-block order randomized; individual trials randomized within blocks. Three measured repetitions per case/configuration + one warmup. Wall clock includes cluster submission, polling (25 ms), scheduling, execution, persistence; excludes startup, independent verification, local partition construction. Worker request counts and JSON body bytes exclude headers and TCP/TLS; status RTT includes server work; accepted CPU/slot-time excludes coordinator, idle, lost work; not total system resource usage. No controlled heterogeneous hardware or WAN comparison; no new Ray/Dask/BOINC performance claims. Prior Joblib local benchmark retained. See raw JSONL and per-part rows for all runs and `analysis/summary.csv` for timing ranges, CV, throughput, RTT, requests and speedups.

## 4. Experimental results

153 measured trials + 51 warmups, all passed per-part/reference checks (204 runs). No logged benchmark failures; no benchmark retries. Six profiles: main 54, transport 12, scale 18, research 27, coarse 12, chunks 30 measured. 58/58 automated tests passed on final Linux source (47 prior + 11 additions).

### Main comparison (median seconds, n=3 each)

| Workload (chunk) | Serial | Warm pool (2) | v0.4.1 fixed | v0.4.1 adaptive | v0.4.2 fixed | v0.4.2 guided |
|---|---:|---:|---:|---:|---:|---:|
| integral 100,000 (1,000) | 0.010 | 0.009 | 2.924 | 2.773 | 0.404 | 0.434 |
| stockout 100,000 (5,000) | 1.100 | 0.625 | 1.113 | 1.231 | 0.952 | 1.257 |
| stockout 200,000 (50,000) | 2.290 | 1.316 | 1.488 | 1.395 | 1.597 | 1.839 |

Small-task exchange improvement is substantial (7.24× versus previous fixed, 86.2% lower wall time), but still far slower than local pool/serial. Worker requests 151→60, body bytes essentially unchanged (35,570→35,541); do not call that a 60% bandwidth reduction. 100k stockout improved 14.5%, 200k stockout regressed 7.3% versus old fixed. For 200k stockout new fixed is 1.43× vs serial, ~21.4% slower than warm pool; nominal parallel efficiency 71.7%. No universal speedup.

### Transport ablation (same new code, legacy vs exchange loop)

| Case | Legacy median s | Exchange median s | Legacy requests | Exchange requests |
|---|---:|---:|---:|---:|
| integral 100,000 | 2.987 | 0.405 | 151 | 62 |
| stockout 100,000 | 1.047 | 0.971 | 37 | 21 |

The comparison isolates combined exchange and immediate refill as a package; not a pure per-handshake experiment. Fewer requests, not necessarily fewer body bytes. No TLS timing inference.

### Coarse workload and scheduler (400k periods, chunk 100k)

| Mode | Median s | Min–max s | Parts | Worker requests | Body bytes |
|---|---:|---:|---:|---:|---:|
| old-fixed | 2.936 | 2.776–2.954 | 4 | 9 | 1654 |
| old-adaptive | 3.169 | 2.719–3.171 | 12 | 26 | 4523 |
| new-fixed | 2.751 | 2.682–2.821 | 4 | 6 | 1756 |
| new-guided | 2.609 | 2.497–2.718 | 4 | 6 | 1764 |

Old adaptive fragmented the 4 initial parts to median 12, with median 26 requests vs 9 fixed. Guided preserved 4 here; no proof of general benefit, or that guided tail splitting caused the timing difference. Tail splitting exercised by focused unit test.

### Local slot scaling (200k stockout, chunk 10k)

| Slots | Median wall s | Throughput periods/s (median) | Speedup vs 1 slot | Relative efficiency | Accepted CPU/slot-time |
|---|---:|---:|---:|---:|---:|---:|
| 1 | 2.682 | 74,582 | 1.000× | 100.0% | 87.0% |
| 2 | 1.628 | 122,834 | 1.647× | 82.3% | 80.5% |
| 4 | 0.932 | 214,607 | 2.877× | 71.9% | 66.2% |

### Chunk sweep (200k stockout, 2 slots)

| Items/part | Local pool s | Cluster fixed s | Cluster worker requests |
|---|---:|---:|---:|
| 1,000 | 1.184 | 2.136 | 143 |
| 5,000 | 1.339 | 1.576 | 42 |
| 10,000 | 1.215 | 1.454 | 21 |
| 50,000 | 1.237 | 1.453 | 6 |
| 100,000 | 1.287 | 1.461 | 3 |

10k–50k nearly tied; 1k clearly slower in this setup; 100k has only two chunks so may lose heterogeneity balance on a physical cluster. For the known two-laptop 10M workload keep historical 100k fixed baseline; sweep around it with repetitions. No universal automatic optimum.

### Research workloads (2 slots, median s)

| Workload | Serial | Warm pool | New fixed | Result |
|---|---:|---:|---:|---:|
| diffusion 30,000 | 0.143 | 0.079 | 0.369 | 0.98048229 |
| diffusion_strict 30,000 | 0.064 | 0.037 | 0.321 | 0.32197604 |
| stockout_buffer 50,000 | 0.561 | 0.357 | 0.605 | 0.03976000 |

All these small research cases were slower on cluster than warm pool. The TLS smoke demonstration used 10k paired trials per scenario: stockout 0.4885 vs buffer 0.0409; diffusion 0.981540625 vs strict 0.321675. All verified, zero retries in demo. Synthetic model, not empirical claims or integration with existing research repository.

## 5. Reliability and compatibility
Final 58/58 Linux unittest passes. New tests cover malformed envelope, invalid result retry, replay, stale token/slot cap, mixed capability, guided tail coverage, cross-node auth, restart, independent diffusion reference, partition invariance and offline revoke. TLS smoke one Linux host with three local worker processes: TLSv1.3 preflight without registration, all workers contributed (7/8/5 parts), cross-node exchange forbidden, drain/rejoin, hard worker loss one retry and verified job completion observed 3.72 s after stop, same-DB coordinator restart two retries and verified completion. No exact outage/downtime claim. Two-way mixed version smoke old/new and new/old both returned prime count 1229, ten parts, no retries. Browser not tested, no new macOS/Windows execution or security audit.

## 6. Rollout and attribution
Start with same two physical devices using fresh credentials and fixed, repeat long and failure experiments per reproduction guide. Invite one consenting participant with one slot; validate setup, resource limits, graceful stop and actual contribution. No expansion to untrusted devices, no public port forwarding. If source is published later choose license, review secret/private metadata, source provenance and obtain authorization. See NETWORK_V042.md and QUICKSTART.md.

Strongest historical facts: 65.7M simulated inventory months including repeat computations; 2 physical computers; 4.10× vs M1 serial and 1.375× vs M1 four-process pool in one long trial; 8 retried parts across two physical fault scenarios. New local facts: 58 tests; 153 measured benchmarks; 7.24× faster previous distributed mode on one tiny workload (not vs serial), 60.3% fewer worker requests; two new synthetic scenario families; 2.88× local scale from one to four slots. Never add historical physical and new local counts as a single physical throughput/adoption metric. No new users.
