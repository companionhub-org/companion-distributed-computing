"""Pull-based worker with multiprocessing and independent heartbeat."""

import concurrent.futures as cf
import multiprocessing as mp
import os
import socket
import sys
import time
import uuid
from concurrent.futures.process import BrokenProcessPool
from pathlib import Path

from .api import APIError
from .compute import KERNELS, execute


def resources():
    cpus = getattr(os, "process_cpu_count", os.cpu_count)() or 1
    try:
        memory = os.sysconf("SC_PHYS_PAGES") * os.sysconf("SC_PAGE_SIZE") // 2**20
    except (AttributeError, ValueError, OSError):
        memory = 0
    return cpus, memory


def timed_execute(kind, args):
    start = time.process_time()
    result = execute(kind, args)
    return result, time.process_time() - start


def validate_limits(slots, memory_mb_per_slot=0):
    cpus, _ = resources()
    max_slots = min(61 if os.name == "nt" else 128, cpus)
    if not 1 <= slots <= max_slots:
        raise ValueError(f"slots must be 1..{max_slots} on this device")
    if memory_mb_per_slot:
        if not sys.platform.startswith("linux"):
            raise ValueError(
                "hard address-space limit is supported on Linux only; use OS controls on other platforms"
            )
        if memory_mb_per_slot < 128:
            raise ValueError("memory limit must be at least 128 MiB per slot")
        import resource

        if not hasattr(resource, "RLIMIT_AS"):
            raise ValueError("RLIMIT_AS unavailable")
        _, hard = resource.getrlimit(resource.RLIMIT_AS)
        if hard != resource.RLIM_INFINITY and memory_mb_per_slot * 2**20 > hard:
            raise ValueError("requested limit exceeds OS hard limit")


def limit_child(memory_mb):
    if memory_mb:
        import resource

        cap = memory_mb * 2**20
        resource.setrlimit(resource.RLIMIT_AS, (cap, cap))


def work(
    client,
    name,
    slots,
    poll=0.05,
    node=None,
    memory_mb_per_slot=0,
    stop_file=None,
    legacy_transport=False,
):
    node = node or uuid.uuid4().hex
    cpus, memory = resources()
    name = name or socket.gethostname()
    validate_limits(slots, memory_mb_per_slot)
    stop_path = Path(stop_file) if stop_file else None

    def new_pool():
        return cf.ProcessPoolExecutor(
            max_workers=slots,
            mp_context=mp.get_context("spawn"),
            initializer=limit_child,
            initargs=(memory_mb_per_slot,),
        )

    active = {}
    registered = False
    next_beat = 0
    lease = 8
    next_claim = 0
    exchange = False
    pool = new_pool()
    try:
        while True:
            draining = bool(stop_path and stop_path.exists())
            if draining and not active:
                print(f"{name}: drained; disconnected", flush=True)
                break
            try:
                if not registered:
                    registration = {
                        "node": node,
                        "name": name,
                        "slots": slots,
                        "cpus": cpus,
                        "memory_mb": memory,
                    }
                    if not legacy_transport:
                        registration["kernels"] = list(KERNELS)
                    try:
                        info = client.call("/api/register", registration)
                    except APIError as exc:
                        if exc.status != 400 or "kernels" not in registration:
                            raise
                        # Older coordinators reject unknown register fields.
                        registration["kernels"] = list(KERNELS[:7])
                        try:
                            info = client.call("/api/register", registration)
                        except APIError as older:
                            if older.status != 400:
                                raise
                            registration.pop("kernels")
                            info = client.call("/api/register", registration)
                    exchange = bool(info.get("exchange_v1")) and not legacy_transport
                    lease = info["lease_seconds"]
                    registered = True
                    next_beat = 0
                now = time.monotonic()
                if now >= next_beat:
                    client.call(
                        "/api/heartbeat",
                        {
                            "node": node,
                            "active": [
                                {"id": t["id"], "token": t["token"]} for t, f in active.values()
                            ],
                        },
                    )
                    next_beat = now + lease / 3
                completed = []
                for key, (task, future) in list(active.items()):
                    if not future.done():
                        continue
                    data = {"task_id": task["id"], "token": task["token"]}
                    try:
                        data["result"], data["cpu_seconds"] = future.result()
                    except Exception as exc:  # noqa: BLE001 - report failed tasks without stopping other jobs
                        data["error"] = str(exc)[:200]
                    completed.append((key, data))
                free = slots - len(active) + len(completed)
                tasks = []
                if exchange and (completed or (not draining and free > 0 and now >= next_claim)):
                    response = client.call(
                        "/api/exchange",
                        {
                            "node": node,
                            "completions": [d for _, d in completed],
                            "count": 0 if draining else free,
                        },
                    )
                    for key, _ in completed:
                        del active[key]
                    tasks = response["tasks"]
                    next_claim = now + (poll if tasks else 0.25)
                elif not exchange:
                    for key, data in completed:
                        try:
                            client.call("/api/complete", dict(node=node, **data))
                        except APIError as exc:
                            if exc.status != 400:
                                raise
                            client.call(
                                "/api/complete",
                                {
                                    "node": node,
                                    "task_id": data["task_id"],
                                    "token": data["token"],
                                    "error": "worker result rejected",
                                },
                            )
                        del active[key]
                    if not draining and len(active) < slots and now >= next_claim:
                        tasks = client.call(
                            "/api/claim", {"node": node, "count": slots - len(active)}
                        )["tasks"]
                        next_claim = now + (poll if tasks else 0.25)
                for task in tasks:
                    try:
                        future = pool.submit(timed_execute, task["kind"], task["args"])
                    except BrokenProcessPool:
                        pool.shutdown(wait=False, cancel_futures=True)
                        pool = new_pool()
                        future = pool.submit(timed_execute, task["kind"], task["args"])
                    active[task["token"]] = (task, future)
                running = [f for _, f in active.values() if not f.done()]
                if running:
                    cf.wait(running, timeout=poll, return_when=cf.FIRST_COMPLETED)
                else:
                    time.sleep(poll)
            except (OSError, RuntimeError) as exc:
                if isinstance(exc, APIError) and exc.status in (401, 403):
                    raise
                # A lost registration may be recovered; malformed results are not retried forever.
                if isinstance(exc, APIError) and exc.status == 400 and not registered:
                    raise
                print(f"{name}: reconnecting ({exc})", flush=True)
                registered = False
                time.sleep(min(1, lease / 3))

    finally:
        pool.shutdown(wait=True, cancel_futures=True)
