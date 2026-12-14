"""Deterministic, allowlisted kernels. No execution of remote code."""

import math
import os

MAX_LIMIT = 100_000_000
MAX_CHUNKS = 10_000
LEGACY_KERNELS = ("primes", "integral", "montecarlo", "stockout")
KERNELS = LEGACY_KERNELS + (
    "stockout_buffer",
    "diffusion",
    "diffusion_strict",
    "stockout_mid",
    "diffusion_seeded",
)
DIFFUSION_AGENTS = 32
DIFFUSION_KERNELS = ("diffusion", "diffusion_strict", "diffusion_seeded")
STOCKOUT_KERNELS = ("stockout", "stockout_buffer", "stockout_mid")


def aggregate(kind, size, values):
    if kind == "primes":
        return sum(values)
    if kind in STOCKOUT_KERNELS:
        return sum(values) / size
    if kind == "montecarlo":
        return 4 * sum(values) / size
    if kind in DIFFUSION_KERNELS:
        return sum(values) / (DIFFUSION_AGENTS * size)
    if kind == "integral":
        return math.fsum(values)
    raise ValueError("unknown kernel")


def valid_result(kind, args, result):
    n = args["end"] - args["start"]
    if kind in DIFFUSION_KERNELS:
        return type(result) is int and 0 <= result <= DIFFUSION_AGENTS * n
    if kind in KERNELS and kind != "integral":
        return type(result) is int and 0 <= result <= n
    return (
        kind == "integral"
        and type(result) in (int, float)
        and 0 <= result <= 4.0 * n / args["size"] + 1e-12
    )


def partition(kind, size, chunk):
    if type(size) is not int or type(chunk) is not int:
        raise ValueError("size and chunk must be integers")
    if not 1 <= size <= MAX_LIMIT or not 1 <= chunk <= 2_000_000:
        raise ValueError("size must be 1..100000000; chunk 1..2000000")
    if (size + chunk - 1) // chunk > MAX_CHUNKS:
        raise ValueError("too many chunks (max 10000)")
    if kind not in KERNELS:
        raise ValueError("unknown kernel")
    return [{"start": a, "end": min(a + chunk, size), "size": size} for a in range(0, size, chunk)]


def estimate_cost(kind, args):
    length = args["end"] - args["start"]
    return length * (
        math.sqrt(max(1, (args["start"] + args["end"]) / 2)) if kind == "primes" else 1
    )


def mix64(n):
    mask = (1 << 64) - 1
    n = (n + 0x9E3779B97F4A7C15) & mask
    n = ((n ^ (n >> 30)) * 0xBF58476D1CE4E5B9) & mask
    n = ((n ^ (n >> 27)) * 0x94D049BB133111EB) & mask
    return n ^ (n >> 31)


def prime_count(start, end):
    # Deliberately CPU-bound, deterministic reference kernel.
    count = int(start <= 2 < end)
    for n in range(max(3, start | 1), end, 2):
        root = math.isqrt(n)
        for d in range(3, root + 1, 2):
            if n % d == 0:
                break
        else:
            count += 1
    return count


def diffusion_trial(index, threshold, extra_seed=False):
    # 32-agent ring, four neighbors, deterministic Bernoulli(approximately 1/4) seeds.
    # Synchronous irreversible threshold cascade, 12 steps or fixed point.
    mask = (1 << DIFFUSION_AGENTS) - 1
    x = mix64(2 * index) & mix64(2 * index + 1) & mask
    if extra_seed:
        x |= mix64((1 << 63) + 2 * index) & mix64((1 << 63) + 2 * index + 1) & mask
    for _ in range(12):
        a = ((x << 1) | (x >> 31)) & mask
        b = ((x << 2) | (x >> 30)) & mask
        c = (x >> 1) | ((x & 1) << 31)
        d = (x >> 2) | ((x & 3) << 30)
        if threshold == 2:
            new = x | (a & b) | (c & d) | ((a | b) & (c | d))
        else:
            new = x | (a & b & (c | d)) | (c & d & (a | b))
        if new == x:
            break
        x = new
    return x.bit_count()


def execute_reference(kind, args):
    start, end, size = (args[k] for k in ("start", "end", "size"))
    if (
        not all(type(v) is int for v in (start, end, size))
        or not 0 <= start < end <= size <= MAX_LIMIT
        or end - start > 2_000_000
    ):
        raise ValueError("invalid task bounds")
    if kind == "primes":
        return prime_count(start, end)
    if kind == "integral":
        # Midpoint quadrature for pi = integral_0^1 4/(1+x*x) dx.
        return math.fsum(4.0 / (1.0 + ((i + 0.5) / size) ** 2) for i in range(start, end)) / size
    if kind in STOCKOUT_KERNELS:
        capacity = {"stockout": 300, "stockout_mid": 315, "stockout_buffer": 330}[kind]
        # Illustrative 30-day inventory risk: 300 units, daily integer demand 5..15.
        # Index-derived deterministic trials; no real business data or fitted distribution.
        return sum(
            sum(5 + mix64(i * 30 + d) % 11 for d in range(30)) > capacity for i in range(start, end)
        )
    if kind in DIFFUSION_KERNELS:
        threshold = 3 if kind == "diffusion_strict" else 2
        return sum(
            diffusion_trial(i, threshold, kind == "diffusion_seeded") for i in range(start, end)
        )
    if kind == "montecarlo":
        # Index-derived pseudo-random points; independent of worker count and chunking.
        scale = 1 << 53
        return sum(
            (mix64(2 * i) >> 11) ** 2 + (mix64(2 * i + 1) >> 11) ** 2 <= scale**2
            for i in range(start, end)
        )
    raise ValueError("unknown kernel")


def execute(kind, args):
    if os.getenv("DC_NUMERIC_BACKEND", "scalar") == "numpy" and kind in STOCKOUT_KERNELS:
        from .vector import execute_vector

        return execute_vector(kind, args)
    return execute_reference(kind, args)
