# Independent private clusters — launch plan

**Boundary:** only consenting, trusted operators and devices. A new participant may run their own separate cluster instead of joining yours. Do not forward ports or use public enrollment. No arbitrary code upload. Use dedicated unprivileged accounts and approved networks, no sensitive data. TLS protects in transit, not a malicious worker or a stolen credential. Python workers have their local process permissions. Owner approval and independent security/licensing review needed before public software release; public website can present aggregate results without opening a compute API.

## Participant experience
1. Obtain approved source ZIP, verify hash and inspect code. Install Python 3.10+; extract to own directory, optional NumPy in a dedicated virtual environment. Run `python examples/home.py info`.
2. Operator creates an individual worker folder with `home.py invite <coordinator-folder> <id> --coordinator-stopped` (or initial `init`). Stop coordinator first. Securely transfer only `worker.json` and `ca.pem`; verify identity and CA fingerprint out of band. Never share admin/read credentials, node map, CA private key, database. Use fresh credentials, not ones previously transferred via Telegram. Restrict firewall to approved peer addresses.
3. Participant runs `python examples/home.py doctor <worker-folder> --slots 1` and `python examples/home.py join <worker-folder> --slots 1`. Optional `--backend numpy` for inventory. Inspect Task Manager/Activity Monitor; slots cap process count, not hard CPU percent. Linux optional address-space cap per compute child, not aggregate memory. No auto-start, no silent install.
4. Operator runs verified research program and views retained contributions dashboard. Participant can inspect their terminal and stop at any time with `home.py leave <worker-folder>` (drain if connected) or Ctrl+C. Stop may take until lease expiry to reflect offline. Never run duplicate processes with same ID.
5. Revoke with `home.py revoke <coordinator-folder> <id> --coordinator-stopped`, restart, verify old credential denied; rotate any compromised credentials. Maintain backup, certificate expiry and recovery plan; certs currently 30 days. Transfer only safe outputs after review.

## Network qualification gates
- M1 + HP: fixed scalar and accelerated runs; exact equality, repeat TLS fault tests and dashboard check. Compare optimized local baseline too.
- 3 machines / independent install: consent, time to first task, install instructions, successful verification, stop/rejoin and revocation. No claims until documented.
- 5, 10, 15 machines: same-workload scaling, requests/latency, slot use, per-node contributions, worker drops, coordinator restart, thermal/memory limits; use a trusted private subnet or explicitly administered VPN with ACLs and hostname/IP matching certificate. VPN operation and 15 devices not yet tested. No NAT forwarding. School computers only with administration and owner authorization.
- Separate independent clusters reduce shared trust and deployment burden. Do not collect their credentials. No central telemetry; opt-in pseudonymous ledger and voluntarily shared sanitized results. `examples/cluster_stats.py` distinguishes devices, users, operators and installations. Accepted parts may later fail numerical verification; only verified outputs used for research claims.

## Publish checklist
Review license, source provenance, third-party dependency licenses, security review, secret scan, raw evidence redaction, contributor policy, support scope. Source candidate excludes private physical logs. Never publish the private archive. Publish aggregate results with exact denominators and version/topology. No claims of external users or distributed superiority until independently demonstrated.

## Invitation
Привет! Я тестирую частный вычислительный кластер для исследовательских симуляций. Если тебе удобно, можно добровольно подключить компьютер на короткую сессию с одним вычислительным процессом. Код открыт для проверки, задачи заранее ограничены, автозапуска нет. Ты можешь отключиться в любой момент. Потребуется доверять локальному ПО; оно не является песочницей. Я дам инструкции, а результаты вычислений проверю отдельно. Если компьютер нужен для других задач, не подключайся.
