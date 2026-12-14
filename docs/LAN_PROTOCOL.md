# Independent physical-device protocol (not a completed experiment)
## 0. Consent and topology
Use 2–4 separately owned/operated physical PCs with permission, private trusted LAN, no sensitive inputs. Coordinator plus two worker PCs is ideal; if the coordinator is also a worker, record this explicitly. No internet port forwarding. Install Python 3.10+ and OpenSSL on coordinator, extract identical archive to each PC, verify SHA256SUMS. Record actual hardware independently: ID, CPU model/cores/threads, RAM, OS/Python, power mode, physical vs VM, network connection/link speed, approximate ping RTT/loss, topology, archive hash, UTC dates. Never include credentials or private IPs in publicly shared data; redact a copy. Run on low-privilege accounts; pause unrelated tasks.

## 1. Provision and connect
Find coordinator's private IPv4 address (example only: 192.168.1.20). From project root on coordinator:
```
python examples/provision_lan.py --ip 192.168.1.20 --nodes laptop-a laptop-b --out ../dc-private
python examples/lan_launch.py ../dc-private/coordinator/admin.json server --host 192.168.1.20 --cert ../dc-private/coordinator/server.pem --key ../dc-private/coordinator/server-key.pem --db ../dc-private/coordinator/cluster.db --lease 8 --policy fixed
```
Restrict firewall TCP 8765 to explicitly approved peers. Generated CA/server certificate expires in 30 days. Coordinator directory includes private keys and all credentials; never transfer it. Transfer ONLY `dc-private/workers/laptop-a` to laptop-a, via a secure channel (and equivalent for b); check OS file permissions, particularly Windows ACLs. Copy matching folder beside its extracted project or use absolute path. On laptop-a:
```
python examples/lan_launch.py ../laptop-a/worker.json worker --name laptop-a --slots 1
```
Laptop-b: same command with b. Keep one running worker process per ID; after stopping, restart with same config. More slots can be tested later. If certificate/identity errors occur stop rather than disabling verification. Coordinator admin config contains admin/read tokens, node map path, CA path, URL. Revoking a node requires stopping coordinator, removing/rotating its token in nodes.json and restarting; wait for old lease expiry. Do not reuse ID concurrently or across devices. No hot revocation.

## 2. Smoke / actual workload
On coordinator in a separate terminal:
```
python examples/lan_launch.py ../dc-private/coordinator/admin.json status
python examples/lan_launch.py ../dc-private/coordinator/admin.json submit stockout --size 100000 --chunk 10000 --wait
python examples/lan_launch.py ../dc-private/coordinator/admin.json audit
```
Expect both nodes online and a completed job, inspect per-node completion counts and tasks. Stockout: 30 daily independent integer demand values (5–15), starting inventory 300, no restock; simulate many months and estimate P(total demand > 300). This is illustrative synthetic risk, not a calibrated business model. Dashboard via HTTPS if CA explicitly trusted in browser, otherwise use CLI.

## 3. Controlled timings
First run `python examples/qualification.py --profile full --repeats 10 --output evidence/local-baseline.jsonl` on the designated fastest worker (also run on slower machines for individual rates). For physical cluster runs use exactly matching inputs; fresh coordinator database or prune old data consistently; dedicated idle LAN. Example:
```
python examples/lan_trial.py --config ../dc-private/coordinator/admin.json --nodes laptop-a laptop-b --kind stockout --size 500000 --chunk 25000 --label two-pc-r01 --output evidence/lan-two-r01.jsonl
```
Repeat for one and two devices, four if available. For one-device condition stop other workers, wait at least one lease and verify `status`; vary slots in separate conditions. Run full-profile cases as specified in qualification.py, randomize condition order using a saved seed, perform and label one discarded warmup per condition, at least 10 measured repeats; keep failures rather than silently rerun. Record ping RTT and throughput separately; no claim of equivalent CPU capacity across heterogeneous devices. Keep coordinator, network and job sizes fixed; compare median, IQR, min/max, speedup relative to same reference PC, and effective slot efficiency only when slots comparable. LAN runner logs progress, per-node state, status RTT, route counters, audit and full local recomputation; verification is excluded from measured elapsed. No physical topology can be inferred by software alone.

## 4. Fault / reconnect (separate from timing baseline)
```
python examples/lan_trial.py --config ../dc-private/coordinator/admin.json --nodes laptop-a laptop-b --kind stockout --size 1000000 --chunk 100000 --fault-node laptop-a --label disconnect-a-r01 --output evidence/lan-fault-r01.jsonl
```
When prompt appears, disconnect laptop-a Wi-Fi or terminate its worker; record actual UTC action time, not prompt time. Keep b alive. Expect lease expiry, retries, job completion and full verification. Reconnect a and restart its worker with same ID, verify online and run another job. Repeat separately with network loss vs process termination; if no retry occurred, mark as invalid injection and retain evidence. From event timestamps and recorded action time calculate fault-to-retry, fault-to-completion; note clock uncertainty. Restart coordinator with same DB separately (not HA). Repeat each condition at least three times. For network constraints compare wired vs Wi-Fi or a controlled traffic shaper on your own test network with documented settings; never impair someone else's network. Record actual RTT/loss, not nominal settings only.

## 5. Return evidence
Return redacted JSONL logs, hardware manifest, archive checksum, CLI status/audit and verification outputs, timestamps/actions, results and anomalies; do not share private credential folders. PASS only when separate physical devices are attested, task results verified, workers rejoin, and fault injection yields retry and correct result. Failures are scientifically useful. A LAN run is not security certification.
