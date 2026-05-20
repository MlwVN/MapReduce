"""Input pre-splitter for the Manager Service.

Splits an input object into N line-aligned chunks at job-creation time
so each mapper pod pulls only its own chunk instead of downloading the
whole file. For 10 mappers on a 1 GB input, this drops total transfer
from 10 GB to 1 GB.

Why line-aligned:
  - Mapper code reads input one line at a time and the line number is
    the `key` argument to `map(key, value)`. Splitting mid-line would
    corrupt that contract.
  - Real Hadoop uses byte ranges with overlap to handle line boundaries
    on streamed input. We don't have streaming SFS reads in this
    project, so the simpler approach is to read the input once on the
    Manager side, split it, and write N independent chunk objects.

Pre-split is OPTIONAL — if a job's input was created the old way (no
chunks under `chunks/`), the mapper falls back to the legacy
download-and-slice path. This is checked by the mapper at runtime via
the presence of an env var (`INPUT_CHUNK_PREFIX`).
"""
from typing import List


def chunk_lines(text: str, num_chunks: int) -> List[str]:
    """Split text into `num_chunks` line-aligned pieces.

    The splitter mirrors `workers.mapper.chunk_range` exactly so the
    distribution is identical to what the legacy slicing path produced
    — one less variable when comparing pre-split vs non-split runs.
    """
    if num_chunks <= 0:
        raise ValueError("num_chunks must be positive")
    lines = text.splitlines(keepends=True)
    total = len(lines)
    per = total // num_chunks
    rem = total % num_chunks
    out: List[str] = []
    cursor = 0
    for i in range(num_chunks):
        size = per + (1 if i < rem else 0)
        out.append("".join(lines[cursor:cursor + size]))
        cursor += size
    return out
