# Starter issues — drafts, not published
- **Windows physical worker acceptance**: Windows 10/11, Python version, `py -3`, TLS CA, one slot, join/leave/rejoin, verified stockout, logs. Acceptance: manifest and evidence; no claim until tested.
- **macOS physical worker acceptance**: Intel/Apple Silicon, Python version, CA verification, one slot, graceful leave, manifest; document missing RAM reporting if any.
- **Dashboard browser acceptance**: run optional browser_smoke in permitted environment; check HTTPS read token, submit disabled/denied, job progress, reconnect, responsive UI. Do not disable browser policy or certificate checks.
- **Independent installation**: tester provisions own coordinator without author intervention, connects second physical device, submits and verifies, documents friction.
- **Heterogeneity benchmark**: 1/2/3 device matrix and raw JSONL, local warm pool comparison and thermal/network notes.
- **Reliability**: worker loss, restart, reconnection, long run and SQLite backup restore; distinguish HA from restart.
- **Docs/UX**: review Russian and English Quick Start, Windows/macOS command differences, private credential handling; improve only observed friction.

## v0.4.2 next contributions (do not expand the core before pilot)
- Reproduce fresh private M1/HP physical performance, record repeated trials and negative cases.
- Run independent one-slot install on a consenting device; record setup friction, stop/rejoin and opt-in feedback.
- Browser/accessibility smoke (all kernels, read/admin roles, status/retry visualization) on macOS/Windows/Linux.
- Review exchange replay/fencing and token revocation with independent security engineer; test certificate expiry and firewall isolation.
- Review ABM specification against actual Information Diffusion research requirements before adding an empirical kernel. No arbitrary code execution.
