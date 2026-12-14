# Reproduce v0.5.0

## Lab
Use Python 3.10+ in separate environment (avoid Dask import-name conflict); optional acceleration `python -m pip install -r requirements-accelerated.txt`. Tested Linux Python 3.13.5/NumPy 2.3.5, 4 CPU-equivalent quota. Physical prior v0.4.1 logs preserved in private archive. Extract exact v0.4.2 source candidate/baseline to sibling path. No public network needed.

```sh
python -m unittest discover -s tests -v
python examples/final_bench.py --baseline ../distributed-computing-v0.4.2 --out main.jsonl --profile main --repeats 3
python examples/final_bench.py --baseline ../distributed-computing-v0.4.2 --out scale.jsonl --profile scale --repeats 3
python examples/control_bench.py --baseline ../distributed-computing-v0.4.2 --out control.jsonl --repeats 5
python examples/compat_smoke.py --baseline ../distributed-computing-v0.4.2
python examples/final_smoke.py --out research.json --size 20000
```

One warmup per configuration, random mode order fixed seed; exact scalar reference outside timing, warm pools, same deterministic range and partitions. Scale uses 2M periods, 100k chunks. Control benchmark precomputes exact one-element prime-count results, exercises State directly with trace callback; not compute or network throughput. Keep all trials including regressions. Raw JSONL retains timing, status RTT, JSON body bytes (not TCP/TLS), accepted CPU/slot-time (not total CPU), task contributions and retries. Startup and verification excluded in compute comparison; research program separately measures verification. No external distributed framework performance claim. Re-run isolated with 5–10 repeats for stronger estimates. No local process count is a physical device count.

## M1 + HP (not run for v0.5.0)
Fresh credentials and separate DB; do not use old shared credentials. `python3` on Mac, `py -3` on Windows. Use same 4+2 slots and fixed 100k chunks for historical comparison. Record OS, Python, backend/version, memory, CPU, SHA, network, thermals, power, exact topology. Run test suite on both. Start private coordinator via QUICKSTART.md and join both workers, first scalar, then NumPy (both machines individually install requirements and run `home.py join ... --backend numpy`). On M1:

```sh
python3 examples/home_bench.py --mode cluster --config ../dc-private/coordinator --nodes fast weak1 --profile long --repeats 5 --label v050-scalar --output scalar-cluster.jsonl
python3 examples/home_bench.py --mode cluster --config ../dc-private/coordinator --nodes fast weak1 --profile long --repeats 5 --label v050-vector --output vector-cluster.jsonl
DC_NUMERIC_BACKEND=scalar python3 examples/home_bench.py --mode local --profile long --slots 4 --repeats 5 --label m1-scalar --output m1-scalar.jsonl
DC_NUMERIC_BACKEND=numpy python3 examples/home_bench.py --mode local --profile long --slots 4 --repeats 5 --label m1-vector --output m1-vector.jsonl
```

Stop and restart workers between backend runs; use new output names, randomize/alternate blocks, ensure environment flag also reaches local pool children. Repeat on HP (PowerShell `$env:DC_NUMERIC_BACKEND='numpy'` and `py -3 ...`). Check same exact 10M result 0.4886231 (verification outside timing); run 1/2/6 slots and optionally 5/10/15 physical devices only after independent enrollment. Test chunk sweep 10k–500k for vectorized workloads; do not compare different algorithms. For fault tests use **scalar** workers to make disconnect observable; see `examples/home_fault.py --help`, `docs/HOME_EXPERIMENT_RU.md` and `docs/PERFORMANCE_REPRODUCE.md`; record action timestamps and retain verification. `home.py leave` and revoke test; `research_program.py` and `cluster_stats.py`; inspect dashboard with read token, do not expose to public. Verify on both OS before claiming new physical performance. Do not reuse or distribute private logs without review.
