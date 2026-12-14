"""Optional bounded-memory NumPy implementation of the same integer stockout model."""

from .compute import MAX_LIMIT


def execute_vector(kind, args):
    import numpy as np

    start, end, size = (args[k] for k in ("start", "end", "size"))
    if (
        not all(type(v) is int for v in (start, end, size))
        or not 0 <= start < end <= size <= MAX_LIMIT
        or end - start > 2_000_000
    ):
        raise ValueError("invalid task bounds")
    capacity = {"stockout": 300, "stockout_mid": 315, "stockout_buffer": 330}[kind]
    total = 0
    for a in range(start, end, 4096):
        x = np.arange(a * 30, min(end, a + 4096) * 30, dtype=np.uint64)
        x += np.uint64(0x9E3779B97F4A7C15)
        x = (x ^ (x >> np.uint64(30))) * np.uint64(0xBF58476D1CE4E5B9)
        x = (x ^ (x >> np.uint64(27))) * np.uint64(0x94D049BB133111EB)
        x ^= x >> np.uint64(31)
        total += int(
            np.count_nonzero((x % np.uint64(11)).reshape(-1, 30).sum(axis=1) > capacity - 150)
        )
    return total
