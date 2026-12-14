# Reproduction guide — v0.4.2

## Lab comparison
The private release includes the original v0.4.1 physical archive unmodified in `baselines/` and a source-only snapshot (`v0.4.1-source.zip`). The latter preserves the exact `distributed/`, `examples/`, `tests/` files of the physical archive, excluding bytecode. Extract it to a separate directory:

```sh
python -m zipfile -e baselines/v0.4.1-source.zip baselines/reproduce
python -m unittest discover -s tests -v
python examples/compat_smoke.py --baseline baselines/reproduce/distributed-computing-v0.4.1
python examples/optimization_bench.py --baseline baselines/reproduce/distributed-computing-v0.4.1 --out evidence/my-main.jsonl --profile main --slots 2 --repeats 3
```

Repeat command with unique output path and `--profile transport`, `scale`, `research`, `coarse`, `chunks`. Use a fresh file each time; never overwrite old evidence. Scale profile requires at least four usable CPU slots. Run one process suite at a time; use `--repeats 10` or more for stronger estimates. Actual v0.4.2 qualification used 3 measured repeats and 1 warmup per configuration/case, modes randomized in blocks with seed 8731, case trials randomized within a mode, warm persistent pool/worker. Same deterministic input and reference kernel; cache of exact recomputed parts outside timing. Independent list implementation tests cover diffusion. Local time excludes partition generation, cluster time includes submit/dispatch/SQLite/transport and polling. Process startup and validation excluded; not an end-to-end setup-time comparison. All local loops used unauthenticated loopback HTTP, no physical separation. Do not infer TLS/wide-area performance. `worker_requests` sums claim/complete/exchange/heartbeat/register; counters capture background polling within measurement and may have response-accounting races. `worker_http_body_bytes` measures JSON bodies, not headers, TCP or TLS bytes. Status RTT is control-plane latency (not actual network RTT); slot CPU fraction is accepted compute child CPU seconds / wall slot-seconds, not total machine utilization. Raw task rows and exact result verification retained. No external distributed framework benchmark in this cycle; v0.4.1 Joblib local comparison remains historical.

Summarize the included evidence with `python examples/summarize_optimization.py evidence/v0.4.2 --out evidence/v0.4.2/analysis` (matplotlib optional for figures; no pip dependency for core runtime).

## Physical comparison (M1 + HP, not performed for v0.4.2)
Use a fresh private cluster, exactly the same M1 4 slots and HP 2 slots as v0.4.1, same Wi-Fi, plugged in, comparable battery/thermal conditions; record Python, OS, CPU, RAM, software SHA, network, slot counts. Stop all work before each trial. Back up old DB; use separate fresh DB per version or restore copied database safely. Do not use old shared credentials. Follow QUICKSTART.md; test `doctor`, `join`, `leave`, revocation and rejoin. Run unit suite on both devices, record passed/skipped. On coordinator, use the correct version's extracted tree and config:

```sh
python3 examples/home_bench.py --mode cluster --config ../dc-private/coordinator --nodes fast weak1 --profile smoke --repeats 3 --label v042-fixed-smoke --output evidence/v042-fixed-smoke.jsonl
python3 examples/home_bench.py --mode cluster --config ../dc-private/coordinator --nodes fast weak1 --profile long --repeats 3 --label v042-fixed-long --output evidence/v042-fixed-long.jsonl
```

Same long profile = 10M inventory months, chunks of 100k. Reproduce v0.4.1 fixed and adaptive with old source; v0.4.2 fixed/guided with new source. For guided, start `python3 examples/home.py server ../dc-private/coordinator --policy guided`; default target floor 1s; for historical adaptive use `--policy adaptive --target-seconds 0.5` on v0.4.2 or old default 0.5. Use repeated trials (prefer 5–10) and randomize/alternate configuration blocks to mitigate temperature/time drift. Run local baseline on M1 `python3 examples/home_bench.py --mode local --profile long --slots 4 --repeats 3 --label m1-pool --output evidence/m1-pool.jsonl`; HP independently with 2 slots using `py -3`. Consider maximum sustainable local pool capacity as separate baseline, not just prior four-slot result. Never compare unequal workloads. Record result 0.4886231 for 10M original stockout. `home_bench` full recomputation is outside recorded time and can be lengthy. Use smoke first.

Fault tests: run `examples/home_fault.py` according to historical HOME_EXPERIMENT_RU. For worker: `--fault worker --target weak1 --size 10000000 --chunk 250000`; for coordinator `--fault coordinator` with same workload; retain evidence of actual actions, offline/reconnect and verification. Record exact action timestamp where possible; harness cannot independently attest physical hardware. Separate fault jobs from speed benchmarks. Run `examples/research_demo.py` for the paired models. Stop and archive stats/audit. Compare medians and range, accepted task counts, CPU and throughput; if new fixed underperforms in long runs, retain the better version for physical usage and investigate before claiming gains. No public network access needed.
