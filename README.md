# Companion Distributed Computing

A Python coordinator and worker system for running predefined numerical workloads across trusted computers. It supports durable task queues, lease recovery, individual node credentials, TLS and a monitoring dashboard.

## Try it locally

Python 3.10+; use a separate virtual environment. Run these commands in three terminals:

```sh
python -m distributed server
python -m distributed worker --slots 2
python -m distributed submit stockout --size 100000 --chunk 10000 --wait
```

Open the local dashboard at http://127.0.0.1:8765. For private network setup and optional NumPy acceleration, see [Quickstart](QUICKSTART.md).

## Results

- 68 regression tests passed on Linux in the December 13, 2026 maintenance cycle.
- Earlier v0.4.1 experiments on two physical computers processed 65.7 million simulated 30-day inventory periods, including repetitions and warmups, across 55 jobs and 1,979 accepted task parts.
- On one 10-million-period trial, the cluster was 4.10× faster than M1 serial execution and 1.375× faster than its four-process local pool. Recovery was also tested after worker disconnection and coordinator restart.

The earlier results are workload-specific. Current physical and performance tests have not been repeated; local execution can be faster for small or vectorized workloads.

[Architecture](docs/ARCHITECTURE.md) · [Performance report](PERFORMANCE_V050.md) · [Research workloads](docs/RESEARCH_V050.md) · [Security](docs/SECURITY.md) · [License](LICENSE)

For trusted private networks only. No arbitrary remote code execution or public worker enrollment.

[Reproducing the checks](REPRODUCIBILITY.md).
