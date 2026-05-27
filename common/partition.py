"""Deterministic hash partitioner shared by mappers and reducers.

Pulled into its own module so the mapper (which writes per-partition) and
the reducer (which sanity-checks that everything it received really does
belong to its partition) use the **exact same** function. A subtle bug I
want to eliminate: Python's builtin `hash()` is salted per-process, so
using it across pods would route the same key to different partitions on
different runs.

Choosing md5: not for security — it's a hash, not a MAC — just for
determinism across Python versions and interpreters. Truncating to the
first 4 bytes gives us a uniform 32-bit integer, which is plenty for up
to a few thousand reducers.
"""
import hashlib
from typing import Any


def partition_for(key: Any, num_reducers: int) -> int:
    """Return the reducer index in [0, num_reducers) for this key.

    Accepts any key type; stringifies it first. For hashable types with a
    stable `repr()` (strings, ints, tuples of strings/ints) this is fine.
    For floats or user-defined classes, be aware that `str()` on two
    "equal" values might differ — in practice that means your mapper
    should emit normalized key types (strings or ints), not floats.
    """
    if num_reducers <= 0:
        raise ValueError("num_reducers must be positive")
    h = hashlib.md5(str(key).encode("utf-8")).digest()
    return int.from_bytes(h[:4], "big") % num_reducers
