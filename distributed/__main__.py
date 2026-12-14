import argparse
import json
import os
import sys
import time
import uuid
from pathlib import Path
from urllib.parse import urlencode

from .api import Client, make_server
from .compute import KERNELS
from .state import State
from .worker import work


def wait(client, jid, timeout=300):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        jobs = client.call("/api/status?" + urlencode({"job": jid}))["jobs"]
        if not jobs:
            raise RuntimeError("job not found")
        if jobs[0]["state"] != "running":
            return jobs[0]
        time.sleep(0.15)
    raise TimeoutError(f"job {jid} still running")


def main():
    p = argparse.ArgumentParser(prog="python -m distributed")
    p.add_argument("--url", default=os.getenv("DC_URL", "http://127.0.0.1:8765"))
    p.add_argument("--token", default=os.getenv("DC_TOKEN", ""))
    subs = p.add_subparsers(dest="cmd", required=True)
    s = subs.add_parser("server")
    s.add_argument("--host", default="127.0.0.1")
    s.add_argument("--port", type=int, default=8765)
    s.add_argument("--db", default="cluster.sqlite3")
    s.add_argument("--lease", type=float, default=8)
    s.add_argument("--attempts", type=int, default=5)
    s.add_argument("--policy", choices=["adaptive", "fixed", "fifo", "guided"], default="fixed")
    s.add_argument("--target-seconds", type=float, default=0.5)
    s.add_argument("--node-tokens-file", default=os.getenv("DC_NODE_TOKENS_FILE"))
    s.add_argument("--cert")
    s.add_argument("--key")
    s.add_argument("--max-jobs", type=int, default=100)
    s.add_argument("--max-tasks", type=int, default=100000)
    s.add_argument("--max-nodes", type=int, default=1000)
    w = subs.add_parser("worker")
    w.add_argument("--name")
    w.add_argument("--node-id", default=os.getenv("DC_NODE_ID"))
    w.add_argument("--slots", type=int, default=1)
    w.add_argument("--memory-mb-per-slot", type=int, default=0)
    w.add_argument("--stop-file")
    w.add_argument("--legacy-transport", action="store_true")
    w.add_argument(
        "--backend", choices=["scalar", "numpy"], default=os.getenv("DC_NUMERIC_BACKEND", "scalar")
    )
    j = subs.add_parser("submit")
    j.add_argument("kind", choices=KERNELS)
    j.add_argument("--size", type=int, required=True)
    j.add_argument("--chunk", type=int, default=100000)
    j.add_argument("--priority", type=int, default=0)
    j.add_argument("--wait", action="store_true")
    j.add_argument("--timeout", type=float, default=300)
    j.add_argument("--request-id")
    s = subs.add_parser("status")
    s.add_argument("--job")
    c = subs.add_parser("cancel")
    c.add_argument("job")
    subs.add_parser("audit")
    subs.add_parser("metrics")
    t = subs.add_parser("tasks")
    t.add_argument("job")
    t.add_argument("--offset", type=int, default=0)
    t.add_argument("--limit", type=int, default=100)
    pr = subs.add_parser("prune")
    pr.add_argument("--older-than-hours", type=float, required=True)
    args = p.parse_args()
    client = Client(
        args.url, os.getenv("DC_WORKER_TOKEN") or args.token if args.cmd == "worker" else args.token
    )
    try:
        if args.cmd == "server":
            if args.host not in ("127.0.0.1", "localhost") and (not args.token or not args.cert):
                p.error("DC_TOKEN and TLS required for non-loopback binding")
            if bool(args.cert) != bool(args.key):
                p.error("supply both --cert and --key")
            if args.lease < 2:
                p.error("lease must be at least 2 seconds")
            state = State(
                args.db,
                args.lease,
                args.attempts,
                policy=args.policy,
                target_seconds=args.target_seconds,
                max_jobs=args.max_jobs,
                max_tasks=args.max_tasks,
                max_nodes=args.max_nodes,
            )
            node_tokens = (
                json.loads(Path(args.node_tokens_file).read_text())
                if args.node_tokens_file
                else None
            )
            if node_tokens is not None and not isinstance(node_tokens, dict):
                raise ValueError("node tokens file must contain an object")
            with make_server(
                state,
                args.host,
                args.port,
                args.token,
                args.cert,
                args.key,
                worker_token=os.getenv("DC_WORKER_TOKEN"),
                read_token=os.getenv("DC_READ_TOKEN"),
                node_tokens=node_tokens,
            ) as server:
                print(
                    f"Distributed Computing listening on {'https' if args.cert else 'http'}://{args.host}:{server.server_port}",
                    flush=True,
                )
                server.serve_forever()
        elif args.cmd == "worker":
            if args.backend == "numpy":
                try:
                    import numpy  # noqa: F401 - fail before registering the worker
                except ImportError:
                    raise ValueError(
                        "NumPy unavailable; install requirements-accelerated.txt or select scalar"
                    )
            os.environ["DC_NUMERIC_BACKEND"] = args.backend
            work(
                client,
                args.name,
                args.slots,
                node=args.node_id,
                memory_mb_per_slot=args.memory_mb_per_slot,
                stop_file=args.stop_file,
                legacy_transport=args.legacy_transport,
            )
        elif args.cmd == "submit":
            out = client.call(
                "/api/submit",
                {
                    "kind": args.kind,
                    "size": args.size,
                    "chunk": args.chunk,
                    "priority": args.priority,
                    "request_id": args.request_id or uuid.uuid4().hex,
                },
            )
            result = wait(client, out["job"], args.timeout) if args.wait else out
            print(json.dumps(result, indent=2))
            if args.wait and result["state"] != "done":
                return 1
        elif args.cmd == "cancel":
            print(json.dumps(client.call("/api/cancel", {"job": args.job})))
        elif args.cmd == "status":
            print(
                json.dumps(
                    client.call(
                        "/api/status" + ("?" + urlencode({"job": args.job}) if args.job else "")
                    ),
                    indent=2,
                )
            )
        elif args.cmd == "tasks":
            print(
                json.dumps(
                    client.call(
                        "/api/tasks?"
                        + urlencode({"job": args.job, "offset": args.offset, "limit": args.limit})
                    ),
                    indent=2,
                )
            )
        elif args.cmd == "metrics":
            print(json.dumps(client.call("/api/metrics"), indent=2))
        elif args.cmd == "audit":
            report = client.call("/api/audit")
            print(json.dumps(report, indent=2))
            return 0 if report["ok"] else 1
        elif args.cmd == "prune":
            print(
                json.dumps(
                    client.call(
                        "/api/prune", {"before": time.time() - 3600 * args.older_than_hours}
                    )
                )
            )
    except KeyboardInterrupt:
        return 130
    except (ValueError, RuntimeError, OSError) as exc:
        print(str(exc), file=sys.stderr)
        return 1
    finally:
        if args.cmd == "server" and "state" in locals():
            state.db.close()


if __name__ == "__main__":
    raise SystemExit(main())
