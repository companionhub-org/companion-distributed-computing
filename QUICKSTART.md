# Private LAN quick start — v0.5.0

Use Python 3.10+ on every device, OpenSSL 1.1.1+/3.x on coordinator, consenting owners, a trusted LAN, and firewall port 8765 restricted to approved peers. Use `python3` (macOS/Linux) or `py -3` (Windows) instead of `python` as needed. New code must be requalified on Windows/macOS. Do not publish secrets or enable port forwarding.

## New cluster
From project root, replace the example IP with the coordinator's actual private IPv4 address. Use fresh config for any new pilot; never reuse credentials previously shared over messaging apps.

```sh
python examples/home.py init --ip 192.168.1.20 --nodes fast weak1 --out ../dc-private
python examples/home.py server ../dc-private/coordinator
```

Send each approved peer only their `dc-private/workers/<id>/worker.json` and `ca.pem` securely, separately from the software. Never send `admin.json`, `nodes.json`, private keys, or coordinator database. Confirm ACLs on Windows. Extract the same v0.5.0 software on both devices.

On M1, in a second terminal:

```sh
python examples/home.py join ../dc-private/workers/fast --slots 4
```

On Windows, if the `weak1` folder is next to the project:

```powershell
py -3 examples/home.py doctor ../weak1 --slots 2
py -3 examples/home.py join ../weak1 --slots 2
```

`doctor` checks TLS trust, reachability and slot limit without registering a node. `join` performs actual credential authentication. Start new friends at one slot; no autostart or hidden background service. Slots limit concurrent compute processes, not CPU %. Linux-only `--memory-mb-per-slot 256` optionally caps per-child virtual address space; not total RAM. Watch temperature, battery, RAM. Ctrl+C or leave at any time.

On coordinator in a third terminal:

```sh
python examples/home.py admin ../dc-private/coordinator status
python examples/home.py admin ../dc-private/coordinator submit stockout --size 100000 --chunk 10000 --wait
python examples/home.py admin ../dc-private/coordinator audit
python examples/research_demo.py --config ../dc-private/coordinator --size 50000 --chunk 5000 --out evidence/my-demo.json
python examples/cluster_stats.py --db ../dc-private/coordinator/cluster.db
```

Stop gracefully from another terminal: `python examples/home.py leave ../weak1`. Check terminal exit; rejoin with the same command. If offline/draining hangs, Ctrl+C; abandoned leases expire. A node can appear online until its lease expires. For an independent cluster, use the same init steps with its own fresh certificate and private database. Dashboard via verified HTTPS only; never disable certificate validation. CLI works if the browser rejects a locally issued CA.

## Invite or remove (offline)
Wait for active jobs to finish, stop coordinator, back up database and private config. Run `python examples/home.py invite ../dc-private/coordinator friend01 --coordinator-stopped`. Transfer only the resulting worker folder. Restart coordinator. To revoke, stop coordinator again and run `python examples/home.py revoke ../dc-private/coordinator friend01 --coordinator-stopped`; restart and delete/retire the old credentials. Revocation is effective on restart; node history is retained. Last credential cannot be removed by this helper; retire the cluster. For suspected leakage rotate all affected credentials and CA if necessary.

## Upgrade
Stop coordinator and all workers, back up database plus private configuration, and use a copy for v0.5.0 tests. Keep v0.4.1 archive and database backup. The schema migration adds a nullable `nodes.kernels` column. New coordinator can serve old workers on legacy kernels; new workers can fall back to old coordinator's register/claim/complete API for old workloads. Do not roll back a DB containing v0.5.0 jobs to old code; restore the pre-upgrade backup. No in-place migration of live service. For physical comparison see [performance reproduction](docs/PERFORMANCE_REPRODUCE.md).

## Optional accelerated inventory backend
On each device that opts in, install in a dedicated virtual environment: `python -m pip install -r requirements-accelerated.txt`. Add `--backend numpy` to the `home.py join` command. Scalar workers can participate in the same cluster and compute identical results. NumPy requires its own memory overhead; do not combine with a low Linux RLIMIT_AS without testing. Keep one slot initially; measure thermal and memory impact. The verifier always uses the scalar reference; accelerated local baselines must also use NumPy.

## Research workflow
`python examples/research_program.py --config ../dc-private/coordinator --size 50000 --chunk 10000 --out research.json` runs six scenarios and fully recomputes each part on the trusted operator host. See docs/RESEARCH_V050.md.
