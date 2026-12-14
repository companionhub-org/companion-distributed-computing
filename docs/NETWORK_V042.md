# Expansion and launch gates

Status: private pilot only. Physical v0.4.1 tests were operator-attested on 2 laptops; v0.4.2 new paths need physical rerun. No third physical device, independent installations, users or contributors claimed.

1. Fresh credentials, same two machines, fixed default. Run smoke, paired research demo, coarse chunk comparison, one worker disconnect/rejoin, same-DB coordinator restart. Obtain logs and repeat long runs at least 5 times. Confirm no wrong parts or unexplained retries, check OS/thermal/resource limits.
2. Invite one consenting independent participant at 1 slot using `home.py invite`; complete one verified scenario, stop/rejoin, ask for explicit opt-in feedback. Allow a separate cluster rather than collecting participant credentials centrally. No NAT port forwarding or public enrollment. Limit firewall to peers; trusted VPN only with approved private subnet, ACLs and verified TLS (not tested here; no VPN implementation).
3. Scale private clusters to 5, 10, then 15 devices only after each stage is qualified. Each stage repeats measurement with consistent workload and baseline, checks scheduler tail, resource and thermal usage, limits, backup, restore, certificate expiration and revoke. School devices require owner and administration permission, dedicated approved windows and no student data. No claim of validated 15-node capacity.
4. Public website/source: publish documentation, sanitized aggregate charts, limitations, installation and demo only after owner approves license and attribution, reviews all files for secrets/private metadata, and completes security review. No public task API. Do not publish the private evidence archive or historical raw traces verbatim. Do not conflate downloads, node IDs, people or installations. The source-only candidate is not yet a licensed public release.

## Usage counts
Local-only `examples/cluster_stats.py --db ...` adds per-node/per-kernel accepted parts, items and CPU seconds, plus total completed items by kernel. Historical `retained_stockout_simulated_months` remains the count of original stockout completed jobs; buffer scenarios are separately listed. Tasks in unfinished jobs may be included in accepted parts; no summing incompatible units. CPU seconds exclude failed attempts, coordinator, idle and missing values. Pruning removes history; export and retain snapshots privately. Pseudonymous voluntary ledger defined in `NETWORK_LAUNCH.md`, consent and verification required. Do not collect hardware serials or automatically call home. Users, operators, independent installations and contributors remain null until attested.

## Invitation draft (Russian)
Привет! Я тестирую небольшой частный вычислительный кластер. Можно подключить твой компьютер на одну короткую сессию с одним вычислительным процессом? Он будет выполнять только заранее заданные математические симуляции, без доступа к твоим файлам через сеть и без автозапуска. Ты можешь прекратить участие в любой момент. Я объясню, что запускается, и дам инструкции; подключение только с твоего согласия. Не устанавливай, если не хочешь или компьютер нужен для других задач. (Код работает с правами локального процесса, не является песочницей; участник должен доверять распространяемому коду.)

## Release checklist
- physical rerun v0.4.2; independent install; private-network security review; revoke test on actual operating systems; dashboard browser check
- choose license and authorship disclosures; check repository history and secrets, publish source-only bundle if approved
- document results and negative cases; invite feedback, no claims of arbitrary code safety, public network, external adoption or cross-framework superiority
