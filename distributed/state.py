"""Durable single-coordinator state machine with leased, fenced task attempts."""

import json
import math
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager

from .compute import (
    KERNELS,
    LEGACY_KERNELS,
    MAX_CHUNKS,
    aggregate,
    estimate_cost,
    partition,
    valid_result,
)


class State:
    def __init__(
        self,
        path,
        lease=8.0,
        attempts=5,
        clock=time.time,
        policy="adaptive",
        target_seconds=0.5,
        max_jobs=100,
        max_tasks=100000,
        max_nodes=1000,
    ):
        if (
            not math.isfinite(lease)
            or lease <= 0
            or attempts < 1
            or policy not in ("fifo", "fixed", "adaptive", "guided")
            or not math.isfinite(target_seconds)
            or target_seconds <= 0
        ):
            raise ValueError("invalid lease/attempts")
        self.clock, self.lease, self.attempts = clock, lease, attempts
        self.policy, self.target_seconds = policy, target_seconds
        self.max_jobs, self.max_tasks, self.max_nodes = max_jobs, max_tasks, max_nodes
        if any(type(x) is not int or x < 1 for x in (max_jobs, max_tasks, max_nodes)):
            raise ValueError("invalid admission limits")
        self.lock = threading.RLock()
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.row_factory = sqlite3.Row
        with self.lock, self.db:
            self.db.executescript("""
            PRAGMA journal_mode=WAL;
            PRAGMA foreign_keys=ON;
            PRAGMA busy_timeout=5000;
            CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY, kind TEXT, size INTEGER,
                chunk INTEGER, created REAL, finished REAL, state TEXT, result TEXT);
            CREATE TABLE IF NOT EXISTS tasks(id TEXT PRIMARY KEY, job TEXT REFERENCES jobs(id),
                seq INTEGER, args TEXT, state TEXT, worker TEXT, token TEXT, deadline REAL,
                attempts INTEGER DEFAULT 0, result TEXT, error TEXT);
            CREATE INDEX IF NOT EXISTS task_queue ON tasks(state,job,seq);
            CREATE INDEX IF NOT EXISTS task_worker ON tasks(worker,state);
            CREATE INDEX IF NOT EXISTS task_expiry ON tasks(deadline) WHERE state='leased';
            CREATE INDEX IF NOT EXISTS task_job_state ON tasks(job,state);
            CREATE TABLE IF NOT EXISTS nodes(id TEXT PRIMARY KEY, name TEXT, slots INTEGER,
                cpus INTEGER, memory_mb INTEGER, last_seen REAL, completed INTEGER DEFAULT 0);
            CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY, at REAL, type TEXT, message TEXT);
            """)
            # Additive migration from v0.1 databases.
            for table, columns in {
                "jobs": {
                    "priority": "INTEGER NOT NULL DEFAULT 0",
                    "last_dispatch": "REAL NOT NULL DEFAULT 0",
                    "request_id": "TEXT",
                },
                "tasks": {
                    "cost": "REAL NOT NULL DEFAULT 0",
                    "started": "REAL",
                    "work_items": "INTEGER NOT NULL DEFAULT 0",
                    "cpu_seconds": "REAL",
                    "completed_at": "REAL",
                },
                "nodes": {"failures": "INTEGER NOT NULL DEFAULT 0", "kernels": "TEXT"},
            }.items():
                existing = {r[1] for r in self.db.execute(f"PRAGMA table_info({table})")}
                for name, declaration in columns.items():
                    if name not in existing:
                        self.db.execute(f"ALTER TABLE {table} ADD COLUMN {name} {declaration}")
            self.db.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS job_request ON jobs(request_id) WHERE request_id IS NOT NULL"
            )
            self.db.execute(
                "CREATE TABLE IF NOT EXISTS rates(node TEXT, kind TEXT, rate REAL, samples INTEGER, PRIMARY KEY(node,kind))"
            )
            for r in self.db.execute(
                "SELECT t.id,t.args,j.kind FROM tasks t JOIN jobs j ON j.id=t.job WHERE t.cost=0 OR t.work_items=0"
            ).fetchall():
                self.db.execute(
                    "UPDATE tasks SET cost=?,work_items=? WHERE id=?",
                    (
                        estimate_cost(r["kind"], json.loads(r["args"])),
                        json.loads(r["args"])["end"] - json.loads(r["args"])["start"],
                        r["id"],
                    ),
                )

    def event(self, kind, msg):
        self.db.execute(
            "INSERT INTO events(at,type,message) VALUES(?,?,?)", (self.clock(), kind, msg)
        )
        self.db.execute("DELETE FROM events WHERE id <= (SELECT max(id)-1000 FROM events)")

    def submit(self, kind, size, chunk, priority=0, request_id=None):
        if type(priority) is not int or not -10 <= priority <= 10:
            raise ValueError("priority must be -10..10")
        if request_id is not None and (
            not isinstance(request_id, str) or not 1 <= len(request_id) <= 128
        ):
            raise ValueError("invalid request_id")
        parts = partition(kind, size, chunk)
        jid = uuid.uuid4().hex[:16]
        with self.lock, self.db:
            if request_id is not None:
                old = self.db.execute(
                    "SELECT * FROM jobs WHERE request_id=?", (request_id,)
                ).fetchone()
                if old:
                    if (old["kind"], old["size"], old["chunk"], old["priority"]) != (
                        kind,
                        size,
                        chunk,
                        priority,
                    ):
                        raise ValueError("request_id already used for different job")
                    return old["id"]
            if (
                self.db.execute("SELECT count(*) FROM jobs WHERE state='running'").fetchone()[0]
                >= self.max_jobs
            ):
                raise ValueError("active job limit reached")
            if (
                self.db.execute("SELECT count(*) FROM tasks").fetchone()[0] + len(parts)
                > self.max_tasks
            ):
                raise ValueError("stored task limit reached; archive terminal jobs")
            self.db.execute(
                "INSERT INTO jobs(id,kind,size,chunk,created,finished,state,result,priority,request_id) VALUES(?,?,?,?,?,NULL,?,NULL,?,?)",
                (jid, kind, size, chunk, self.clock(), "running", priority, request_id),
            )
            self.db.executemany(
                "INSERT INTO tasks(id,job,seq,args,state,cost,work_items) VALUES(?,?,?,?,?,?,?)",
                [
                    (
                        f"{jid}:{i}",
                        jid,
                        i,
                        json.dumps(p),
                        "queued",
                        estimate_cost(kind, p),
                        p["end"] - p["start"],
                    )
                    for i, p in enumerate(parts)
                ],
            )
            self.event("job", f"{jid} submitted ({len(parts)} tasks)")
        return jid

    def register(self, node, name, slots, cpus, memory_mb, kernels=None):
        if kernels is None:
            kernels = list(LEGACY_KERNELS)
        if (
            not isinstance(kernels, list)
            or not kernels
            or len(kernels) > len(KERNELS)
            or any(not isinstance(k, str) or k not in KERNELS for k in kernels)
            or len(set(kernels)) != len(kernels)
        ):
            raise ValueError("invalid kernel capabilities")
        if (
            not isinstance(node, str)
            or not 1 <= len(node) <= 64
            or not isinstance(name, str)
            or not 1 <= len(name) <= 100
        ):
            raise ValueError("invalid node identity")
        if (
            not all(type(v) is int for v in (slots, cpus, memory_mb))
            or not 1 <= slots <= 128
            or not 1 <= cpus <= 4096
            or memory_mb < 0
        ):
            raise ValueError("invalid resource metadata")
        with self.lock, self.db:
            old = self.db.execute("SELECT id FROM nodes WHERE id=?", (node,)).fetchone()
            if (
                not old
                and self.db.execute("SELECT count(*) FROM nodes").fetchone()[0] >= self.max_nodes
            ):
                raise ValueError("node limit reached; prune offline nodes")
            self.db.execute(
                """INSERT INTO nodes(id,name,slots,cpus,memory_mb,last_seen,kernels) VALUES(?,?,?,?,?,?,?)
                ON CONFLICT(id) DO UPDATE SET name=excluded.name,slots=excluded.slots,cpus=excluded.cpus,
                memory_mb=excluded.memory_mb,last_seen=excluded.last_seen,kernels=excluded.kernels""",
                (node, name, slots, cpus, memory_mb, self.clock(), json.dumps(kernels)),
            )
            if not old:
                self.event("node", f"{name} joined ({slots} slots)")
        return {
            "lease_seconds": self.lease,
            "policy": self.policy,
            "target_seconds": self.target_seconds,
            "exchange_v1": True,
        }

    def _finish(self, jid):
        job = self.db.execute("SELECT * FROM jobs WHERE id=?", (jid,)).fetchone()
        if job["state"] != "running":
            return
        if self.db.execute(
            "SELECT 1 FROM tasks WHERE job=? AND state='failed' LIMIT 1", (jid,)
        ).fetchone():
            self.db.execute(
                "UPDATE jobs SET state='failed',finished=? WHERE id=?", (self.clock(), jid)
            )
            self.db.execute(
                "UPDATE tasks SET state='cancelled',deadline=NULL WHERE job=? AND state IN ('queued','leased')",
                (jid,),
            )
            self.event("failure", f"{jid} failed (retry budget exhausted)")
        elif not self.db.execute(
            "SELECT 1 FROM tasks WHERE job=? AND state IN ('queued','leased') LIMIT 1", (jid,)
        ).fetchone():
            results = [
                json.loads(r[0])
                for r in self.db.execute(
                    "SELECT result FROM tasks WHERE job=? ORDER BY seq", (jid,)
                )
            ]
            result = aggregate(job["kind"], job["size"], results)
            self.db.execute(
                "UPDATE jobs SET state='done',finished=?,result=? WHERE id=?",
                (self.clock(), json.dumps(result), jid),
            )
            self.event("job", f"{jid} completed")

    def _retry(self, task, reason):
        state = "failed" if task["attempts"] >= self.attempts else "queued"
        self.db.execute(
            "UPDATE tasks SET state=?,worker=NULL,token=NULL,deadline=NULL,error=? WHERE id=?",
            (state, reason, task["id"]),
        )
        if task["worker"]:
            self.db.execute("UPDATE nodes SET failures=failures+1 WHERE id=?", (task["worker"],))
        self.event(
            "retry" if state == "queued" else "failure",
            f"{task['id']} {reason}; attempt {task['attempts']}",
        )
        self._finish(task["job"])

    def _expire(self):
        expired = self.db.execute(
            "SELECT * FROM tasks WHERE state='leased' AND deadline<=?", (self.clock(),)
        ).fetchall()
        for task in expired:
            # A prior failure in this batch may have cancelled the whole job.
            current = self.db.execute(
                "SELECT state FROM tasks WHERE id=?", (task["id"],)
            ).fetchone()
            if current["state"] == "leased":
                self._retry(task, "lease expired")

    def _touch(self, node):
        if not isinstance(node, str):
            raise ValueError("invalid node identity")  # noqa: TRY004 - public validation contract
        if not self.db.execute(
            "UPDATE nodes SET last_seen=? WHERE id=?", (self.clock(), node)
        ).rowcount:
            raise ValueError("unregistered worker")

    @contextmanager
    def _write(self):
        with self.lock:
            if self.db.in_transaction:
                yield
            else:
                with self.db:
                    yield

    def claim(self, node, count):
        if type(count) is not int or not 0 <= count <= 128:
            raise ValueError("invalid count")
        with self._write():
            self._expire()
            self._touch(node)
            record = self.db.execute(
                "SELECT slots,kernels FROM nodes WHERE id=?", (node,)
            ).fetchone()
            slots = record["slots"]
            kernels = json.loads(record["kernels"]) if record["kernels"] else LEGACY_KERNELS
            placeholders = ",".join("?" for _ in kernels)
            leased = self.db.execute(
                "SELECT count(*) FROM tasks WHERE worker=? AND state='leased'", (node,)
            ).fetchone()[0]
            count = min(count, max(0, slots - leased))
            out = []
            for _ in range(count):
                # Priority first; rotate equally prioritized jobs by last dispatch.
                order = (
                    "j.created,t.seq"
                    if self.policy == "fifo"
                    else "j.priority DESC,j.last_dispatch,j.created,t.attempts DESC,t.cost DESC,t.seq"
                )
                t = self.db.execute(
                    f"""SELECT t.*,j.kind,j.chunk FROM tasks t JOIN jobs j ON j.id=t.job
                    WHERE t.state='queued' AND j.state='running' AND j.kind IN ({placeholders}) ORDER BY {order} LIMIT 1""",
                    kernels,
                ).fetchone()
                if t is None:
                    break
                args = json.loads(t["args"])
                cost = t["cost"]
                # Guided is conservative: preserve the user's chunks until the tail of a job.
                # Split only an oversized, never-attempted part, and only with measured rate.
                allow_split = self.policy == "adaptive"
                if self.policy == "guided" and t["attempts"] == 0:
                    queued = self.db.execute(
                        "SELECT count(*) FROM tasks WHERE job=? AND state='queued'", (t["job"],)
                    ).fetchone()[0]
                    peers = self.db.execute(
                        "SELECT slots,kernels FROM nodes WHERE last_seen>?",
                        (self.clock() - self.lease,),
                    ).fetchall()
                    eligible_slots = sum(
                        p["slots"]
                        for p in peers
                        if t["kind"]
                        in (json.loads(p["kernels"]) if p["kernels"] else LEGACY_KERNELS)
                    )
                    allow_split = eligible_slots > 1 and queued < eligible_slots
                if allow_split and t["attempts"] == 0:
                    rate = self.db.execute(
                        "SELECT rate,samples FROM rates WHERE node=? AND kind=?", (node, t["kind"])
                    ).fetchone()
                    length = args["end"] - args["start"]
                    # Never split retries; bound fragmentation and preserve disjoint coverage.
                    target_seconds = (
                        self.target_seconds
                        if self.policy == "adaptive"
                        else max(1.0, self.target_seconds)
                    )
                    if rate and rate["samples"] >= 2 and cost > rate["rate"] * target_seconds * 1.5:
                        # Solve for estimated prefix cost rather than assuming constant
                        # cost per item (prime trial division varies across the range).
                        target = rate["rate"] * target_seconds
                        lo, hi = max(1, t["chunk"] // 4), length
                        lo = min(lo, hi)
                        while lo < hi:
                            mid = (lo + hi + 1) // 2
                            if (
                                estimate_cost(t["kind"], {**args, "end": args["start"] + mid})
                                <= target
                            ):
                                lo = mid
                            else:
                                hi = mid - 1
                        wanted = lo
                        if (
                            wanted < length
                            and (
                                self.policy != "guided"
                                or length - wanted >= max(1, t["chunk"] // 4)
                            )
                            and self.db.execute(
                                "SELECT count(*) FROM tasks WHERE job=?", (t["job"],)
                            ).fetchone()[0]
                            < MAX_CHUNKS
                            and self.db.execute("SELECT count(*) FROM tasks").fetchone()[0]
                            < self.max_tasks
                        ):
                            tail = {**args, "start": args["start"] + wanted}
                            args = {**args, "end": tail["start"]}
                            seq = self.db.execute(
                                "SELECT max(seq)+1 FROM tasks WHERE job=?", (t["job"],)
                            ).fetchone()[0]
                            self.db.execute(
                                "INSERT INTO tasks(id,job,seq,args,state,cost,work_items) VALUES(?,?,?,?,?,?,?)",
                                (
                                    f"{t['job']}:{seq}",
                                    t["job"],
                                    seq,
                                    json.dumps(tail),
                                    "queued",
                                    estimate_cost(t["kind"], tail),
                                    tail["end"] - tail["start"],
                                ),
                            )
                            cost = estimate_cost(t["kind"], args)
                token = uuid.uuid4().hex
                now = self.clock()
                self.db.execute(
                    "UPDATE tasks SET state='leased',worker=?,token=?,deadline=?,attempts=attempts+1,started=?,args=?,cost=?,work_items=? WHERE id=?",
                    (
                        node,
                        token,
                        now + self.lease,
                        now,
                        json.dumps(args),
                        cost,
                        args["end"] - args["start"],
                        t["id"],
                    ),
                )
                self.db.execute("UPDATE jobs SET last_dispatch=? WHERE id=?", (now, t["job"]))
                out.append({"id": t["id"], "kind": t["kind"], "args": args, "token": token})
            return out

    def heartbeat(self, node, active):
        if not isinstance(active, list) or len(active) > 128:
            raise ValueError("invalid active list")
        if any(
            not isinstance(t, dict)
            or set(t) != {"id", "token"}
            or not all(isinstance(t[k], str) for k in ("id", "token"))
            for t in active
        ):
            raise ValueError("invalid active entry")
        with self.lock, self.db:
            self._expire()
            self._touch(node)
            renewed = []
            for t in active:
                if self.db.execute(
                    "UPDATE tasks SET deadline=? WHERE id=? AND token=? AND worker=? AND state='leased'",
                    (self.clock() + self.lease, t["id"], t["token"], node),
                ).rowcount:
                    renewed.append(t["id"])
            return renewed

    def complete(self, node, task_id, token, result=None, error=None, cpu_seconds=None):
        if cpu_seconds is not None and (
            type(cpu_seconds) not in (int, float) or not 0 <= cpu_seconds <= 86400
        ):
            raise ValueError("invalid CPU measurement")
        if not all(isinstance(x, str) for x in (node, task_id, token)) or (
            error is not None and not isinstance(error, str)
        ):
            raise ValueError("invalid completion")
        with self._write():
            self._expire()
            self._touch(node)
            task = self.db.execute(
                "SELECT t.*,j.kind FROM tasks t JOIN jobs j ON j.id=t.job WHERE t.id=?", (task_id,)
            ).fetchone()
            if not task or task["worker"] != node or task["token"] != token:
                return "stale"
            if task["state"] == "done":
                return "duplicate"
            if task["state"] != "leased":
                return "stale"
            if error is not None:
                self._retry(task, error[:200])
                return "failed" if task["attempts"] >= self.attempts else "retry"
            args = json.loads(task["args"])
            if not valid_result(task["kind"], args, result):
                raise ValueError("invalid result")
            self.db.execute(
                "UPDATE tasks SET state='done',result=?,deadline=NULL,cpu_seconds=?,completed_at=? WHERE id=?",
                (json.dumps(result), cpu_seconds, self.clock(), task_id),
            )
            self.db.execute("UPDATE nodes SET completed=completed+1 WHERE id=?", (node,))
            if task["started"] is not None:
                duration = max(0.01, self.clock() - task["started"])
                rate = task["cost"] / duration
                self.db.execute(
                    """INSERT INTO rates VALUES(?,?,?,1) ON CONFLICT(node,kind) DO UPDATE SET
                    rate=0.7*rates.rate+0.3*excluded.rate,samples=rates.samples+1""",
                    (node, task["kind"], rate),
                )
            self._finish(task["job"])
            return "accepted"

    def exchange(self, node, completions, count):
        """Bounded completion/claim round trip. Each completion is fenced and durable.
        One transaction across the batch and refill; replay is safe for completed attempts. Lost claims
        expire normally. Reject malformed envelopes before changing state.
        """
        if (
            type(count) is not int
            or not 0 <= count <= 128
            or not isinstance(completions, list)
            or len(completions) > 128
        ):
            raise ValueError("invalid exchange")
        allowed = {"task_id", "token", "result", "error", "cpu_seconds"}
        for item in completions:
            if (
                not isinstance(item, dict)
                or not {"task_id", "token"} <= item.keys()
                or not item.keys() <= allowed
                or not all(isinstance(item[k], str) for k in ("task_id", "token"))
            ):
                raise ValueError("invalid completion envelope")
        with self.lock, self.db:
            self.db.execute("BEGIN IMMEDIATE")
            statuses = []
            for item in completions:
                try:
                    status = self.complete(node, **item)
                except ValueError:
                    status = self.complete(
                        node, item["task_id"], item["token"], error="worker result rejected"
                    )
                statuses.append(status)
            return {"statuses": statuses, "tasks": self.claim(node, count)}

    def cancel(self, job):
        with self.lock, self.db:
            row = self.db.execute("SELECT state FROM jobs WHERE id=?", (job,)).fetchone()
            if not row:
                raise ValueError("job not found")
            if row["state"] != "running":
                return row["state"]
            self.db.execute(
                "UPDATE jobs SET state='cancelled',finished=? WHERE id=?", (self.clock(), job)
            )
            self.db.execute(
                "UPDATE tasks SET state='cancelled',deadline=NULL WHERE job=? AND state IN ('queued','leased')",
                (job,),
            )
            self.event("job", f"{job} cancelled")
            return "cancelled"

    def snapshot(self, jid=None):
        with self.lock, self.db:
            self._expire()
            now = self.clock()
            jobs = []
            rows = (
                self.db.execute("SELECT * FROM jobs WHERE id=?", (jid,))
                if jid
                else self.db.execute("SELECT * FROM jobs ORDER BY created DESC LIMIT 50")
            )
            for j in rows.fetchall():
                job = dict(j)
                job.pop("request_id", None)
                job["result"] = json.loads(job["result"]) if job["result"] is not None else None
                job["elapsed_seconds"] = max(
                    0, (job["finished"] if job["finished"] is not None else now) - job["created"]
                )
                job["counts"] = dict(
                    self.db.execute(
                        "SELECT state,count(*) FROM tasks WHERE job=? GROUP BY state", (job["id"],)
                    ).fetchall()
                )
                job["completed_items"] = self.db.execute(
                    "SELECT coalesce(sum(work_items),0) FROM tasks WHERE job=? AND state='done'",
                    (job["id"],),
                ).fetchone()[0]
                job["progress"] = job["completed_items"] / job["size"]
                job["retries"] = self.db.execute(
                    "SELECT coalesce(sum(max(0,attempts-1)),0) FROM tasks WHERE job=?", (job["id"],)
                ).fetchone()[0]
                jobs.append(job)
            nodes = []
            for n in self.db.execute(
                "SELECT * FROM nodes ORDER BY last_seen DESC LIMIT 200"
            ).fetchall():
                node = dict(n)
                node["kernels"] = json.loads(n["kernels"]) if n["kernels"] else list(LEGACY_KERNELS)
                node["online"] = now - node["last_seen"] < self.lease
                node["active"] = self.db.execute(
                    "SELECT count(*) FROM tasks WHERE worker=? AND state='leased'", (node["id"],)
                ).fetchone()[0]
                node["rates"] = {
                    r["kind"]: {"units_per_second": round(r["rate"], 2), "samples": r["samples"]}
                    for r in self.db.execute("SELECT * FROM rates WHERE node=?", (n["id"],))
                }
                nodes.append(node)
            return {
                "jobs": jobs,
                "nodes": nodes,
                "events": [
                    dict(e)
                    for e in self.db.execute("SELECT * FROM events ORDER BY id DESC LIMIT 30")
                ],
                "lease_seconds": self.lease,
                "policy": self.policy,
                "target_seconds": self.target_seconds,
            }

    def contributions(self):
        """Retained accepted parts, not verified people or independent installations."""
        with self.lock:
            rows = self.db.execute("""SELECT t.worker AS node_id,j.kind,count(*) AS parts,
                sum(t.work_items) AS items,sum(t.cpu_seconds) AS cpu_seconds
                FROM tasks t JOIN jobs j ON j.id=t.job WHERE t.state='done'
                GROUP BY t.worker,j.kind ORDER BY t.worker,j.kind""").fetchall()
            return {
                "rows": [dict(r) for r in rows],
                "scope": "retained accepted parts; not all verified; includes unfinished jobs; no people count",
            }

    def maintenance(self):
        """Expire leases even when no clients are polling."""
        with self.lock, self.db:
            self._expire()

    def prune(self, before):
        """Explicit retention operation: remove old terminal jobs and offline nodes.
        Removing jobs also removes their idempotency keys. Never removes active work.
        """
        if (
            type(before) not in (int, float)
            or not -math.inf < before <= self.clock() - self.lease
            or (type(before) is int and before < -(2**63))
        ):
            raise ValueError("cutoff must be at least one lease in the past")
        with self.lock, self.db:
            self._expire()
            where = "state!='running' AND finished<?"
            self.db.execute(
                f"DELETE FROM tasks WHERE job IN (SELECT id FROM jobs WHERE {where})", (before,)
            )
            jobs = self.db.execute(f"DELETE FROM jobs WHERE {where}", (before,)).rowcount
            # Keep identities referenced by remaining attempts (including duplicate suppression).
            self.db.execute(
                "DELETE FROM rates WHERE node IN (SELECT id FROM nodes WHERE last_seen<? AND id NOT IN (SELECT worker FROM tasks WHERE worker IS NOT NULL))",
                (before,),
            )
            nodes = self.db.execute(
                "DELETE FROM nodes WHERE last_seen<? AND id NOT IN (SELECT worker FROM tasks WHERE worker IS NOT NULL)",
                (before,),
            ).rowcount
            self.event("maintenance", f"pruned {jobs} jobs and {nodes} nodes")
            return {"jobs": jobs, "nodes": nodes}

    def audit(self):
        """Read-only consistency check under the coordinator lock; no recomputation."""
        errors = []
        with self.lock:
            errors.extend(r[0] for r in self.db.execute("PRAGMA integrity_check") if r[0] != "ok")
            errors.extend(
                f"foreign key: {tuple(r)}" for r in self.db.execute("PRAGMA foreign_key_check")
            )
            jobs = self.db.execute("SELECT * FROM jobs").fetchall()
            for j in jobs:
                tasks = self.db.execute("SELECT * FROM tasks WHERE job=?", (j["id"],)).fetchall()
                ranges = []
                for t in tasks:
                    a = json.loads(t["args"])
                    ranges.append((a["start"], a["end"]))
                    if (
                        not 0 <= a["start"] < a["end"] <= j["size"]
                        or a["size"] != j["size"]
                        or t["work_items"] != a["end"] - a["start"]
                    ):
                        errors.append(f"{t['id']}: invalid range")
                    if t["state"] == "leased" and (
                        not t["worker"] or not t["token"] or t["deadline"] is None
                    ):
                        errors.append(f"{t['id']}: incomplete lease")
                    if t["state"] == "done" and t["result"] is None:
                        errors.append(f"{t['id']}: missing result")
                pos = 0
                for a, b in sorted(ranges):
                    if a != pos:
                        errors.append(f"{j['id']}: gap/overlap at {pos}")
                    pos = b
                if pos != j["size"]:
                    errors.append(f"{j['id']}: wrong coverage")
                if j["state"] == "done" and (
                    any(t["state"] != "done" for t in tasks) or j["result"] is None
                ):
                    errors.append(f"{j['id']}: incomplete terminal job")
                if j["state"] != "running" and any(
                    t["state"] in ("queued", "leased") for t in tasks
                ):
                    errors.append(f"{j['id']}: terminal job has active tasks")
            return {"ok": not errors, "errors": errors, "jobs": len(jobs)}

    def task_page(self, job, offset=0, limit=100):
        if (
            not isinstance(job, str)
            or type(offset) is not int
            or type(limit) is not int
            or not 0 <= offset <= MAX_CHUNKS
            or not 1 <= limit <= 200
        ):
            raise ValueError("invalid task page")
        with self.lock, self.db:
            if not self.db.execute("SELECT 1 FROM jobs WHERE id=?", (job,)).fetchone():
                raise ValueError("unknown job")
            total = self.db.execute("SELECT count(*) FROM tasks WHERE job=?", (job,)).fetchone()[0]
            rows = []
            for r in self.db.execute(
                "SELECT id,seq,args,state,worker,attempts,result,error,cost,work_items,cpu_seconds,started,completed_at FROM tasks WHERE job=? ORDER BY seq LIMIT ? OFFSET ?",
                (job, limit, offset),
            ):
                item = dict(r)
                item["args"] = json.loads(item["args"])
                item["result"] = json.loads(item["result"]) if item["result"] is not None else None
                rows.append(item)
            return {"job": job, "offset": offset, "limit": limit, "total": total, "tasks": rows}
