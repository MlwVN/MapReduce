"""Pluggable serialization codec for intermediate (mapper -> reducer) records.

Why this exists: JSONL is great for debugging but heavy on the wire — every
key is a string, there's no length prefix, and Python's json.dumps is
several times slower than msgpack for the same payload. For real workloads
this is the difference between hours and tens of minutes on the shuffle
phase.

Codec selection is via env var (`MR_INTERMEDIATE_CODEC`). Read on every
call rather than at import time so a single process can flip codecs
mid-test without reloading the module. Default stays JSONL.

To enable msgpack across a deployment, set MR_INTERMEDIATE_CODEC=msgpack
on the worker pod env (add it once in master/k8s_jobs.py and every worker
inherits). Both mapper and reducer must agree, but they share env via the
same Job spec so that's automatic.

Wire formats:
  jsonl    one JSON object per line, UTF-8 text
  msgpack  length-prefixed (4-byte big-endian) msgpack blobs concatenated
"""
import io
import json
import os
import struct
from typing import Iterable, Iterator


def _current_codec() -> str:
    return os.environ.get("MR_INTERMEDIATE_CODEC", "jsonl").lower()


def _msgpack_available() -> bool:
    try:
        import msgpack  # noqa: F401
        return True
    except ImportError:
        return False


def encode(records: Iterable[dict]) -> bytes:
    """Serialize an iterable of {"key", "value"} dicts to bytes."""
    codec = _current_codec()
    if codec == "msgpack":
        if not _msgpack_available():
            raise RuntimeError(
                "MR_INTERMEDIATE_CODEC=msgpack but msgpack not installed; "
                "pip install msgpack or unset the env var"
            )
        import msgpack
        buf = io.BytesIO()
        for rec in records:
            payload = msgpack.packb(rec, use_bin_type=True)
            buf.write(struct.pack(">I", len(payload)))
            buf.write(payload)
        return buf.getvalue()
    # default: JSONL
    buf = io.StringIO()
    for rec in records:
        buf.write(json.dumps(rec, ensure_ascii=False))
        buf.write("\n")
    return buf.getvalue().encode("utf-8")


def decode(data: bytes) -> Iterator[dict]:
    """Stream-decode the bytes back into dicts."""
    codec = _current_codec()
    if codec == "msgpack":
        if not _msgpack_available():
            raise RuntimeError(
                "MR_INTERMEDIATE_CODEC=msgpack but msgpack not installed"
            )
        import msgpack
        view = memoryview(data)
        offset = 0
        n = len(view)
        while offset < n:
            if offset + 4 > n:
                raise ValueError("truncated length prefix in msgpack stream")
            (length,) = struct.unpack(">I", view[offset:offset + 4])
            offset += 4
            if offset + length > n:
                raise ValueError("truncated payload in msgpack stream")
            yield msgpack.unpackb(view[offset:offset + length], raw=False)
            offset += length
        return
    # default: JSONL
    text = data.decode("utf-8")
    for line in text.splitlines():
        if line.strip():
            yield json.loads(line)

