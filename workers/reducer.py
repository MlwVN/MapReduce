"""Reducer worker — runs inside a `reducer-{job_id}-{index}` K8s Job.

Reads its assigned partition from EVERY mapper (mapper-side partitioning —
there is no Grouper anymore), merge-groups values by key, runs the user's
reduce() on each group, and writes the final output shard.

Object layout it reads from:
  jobs/{job_id}/intermediate/partition-{PI:05d}/mapper-{*:05d}.jsonl

Required env vars (set by master/k8s_jobs.py::build_reducer_job):

    JOB_ID                REDUCER_BUCKET
    REDUCER_INDEX         REDUCER_PATH
    NUM_MAPPERS           OUTPUT_BUCKET
    INTERMEDIATE_BUCKET   OUTPUT_PATH
"""
import json
import os
import sys
import traceback
from collections import defaultdict
from typing import Any, Dict, Iterable, List

from common.sfs_client import SFSClient
from common.user_script import load_reducer


def _flatten_result(original_key: Any, result: Any) -> Iterable[dict]:
    """Accept either of two reducer contracts:

      (a) `reduce(key, values)` returns a single value  -> emit one record
          keyed by `original_key`.
      (b) `reduce(key, values)` yields (k, v) tuples     -> emit each.
    """
    if result is None:
        return
    # Strings/numbers/bools/dicts are scalar results, even though some of
    # them are technically iterable (str).
    if isinstance(result, (str, bytes, int, float, bool, dict)):
        yield {"key": original_key, "value": result}
        return
    try:
        iterator = iter(result)
    except TypeError:
        yield {"key": original_key, "value": result}
        return
    for item in iterator:
        if isinstance(item, tuple) and len(item) == 2:
            yield {"key": item[0], "value": item[1]}
        else:
            yield {"key": original_key, "value": item}


def merge_partition(
    sfs: SFSClient, inter_bucket: str, job_id: str, partition_idx: int
) -> Dict[Any, List[Any]]:
    """Read every mapper's contribution for this partition and merge.

    Returns a dict mapping key -> list-of-values. This is the equivalent
    of what the old Grouper pod used to do, except it's now sharded across
    reducers: reducer 0 only merges partition-00000, reducer 1 only merges
    partition-00001, etc. Total memory use is therefore ~1/M of the old
    design.
    """
    prefix = f"jobs/{job_id}/intermediate/partition-{partition_idx:05d}/"
    objects = sfs.list_objects(inter_bucket, prefix)
    if not objects:
        print(f"[reducer {partition_idx}] no input files under {prefix}")
        return {}

    from common.intermediate_codec import decode as codec_decode

    grouped: Dict[Any, List[Any]] = defaultdict(list)
    total = 0
    for obj in sorted(objects):  # sorted order -> deterministic output
        # Codec is selected by MR_INTERMEDIATE_CODEC env var, must match
        # what the mapper used. Reading raw bytes works for both JSONL
        # (codec decodes UTF-8 internally) and msgpack (binary length-
        # prefixed stream).
        data = sfs.get_bytes(inter_bucket, obj)
        for rec in codec_decode(data):
            grouped[rec["key"]].append(rec["value"])
            total += 1

    print(
        f"[reducer {partition_idx}] merged {total} records from "
        f"{len(objects)} mapper files into {len(grouped)} distinct keys"
    )
    return grouped


def main() -> None:
    job_id = os.environ["JOB_ID"]
    idx = int(os.environ["REDUCER_INDEX"])

    inter_bucket = os.environ["INTERMEDIATE_BUCKET"]
    reducer_bucket = os.environ["REDUCER_BUCKET"]
    reducer_path = os.environ["REDUCER_PATH"]
    out_bucket = os.environ["OUTPUT_BUCKET"]
    out_prefix = os.environ["OUTPUT_PATH"].rstrip("/")

    sfs = SFSClient()
    sfs.ensure_bucket(out_bucket)

    # 1. Pull user reducer code.
    reducer_src = sfs.get_text(reducer_bucket, reducer_path)
    reduce_fn = load_reducer(reducer_src)

    # 2. Read this partition's slice from every mapper and group by key.
    grouped = merge_partition(sfs, inter_bucket, job_id, idx)

    # 3. Apply user reduce() in deterministic key order. Sorting by
    #    (type_name, repr) lets us handle mixed-type keys without crashing
    #    on "str < int" comparisons.
    out_records: List[dict] = []
    for key in sorted(grouped.keys(), key=lambda k: (type(k).__name__, repr(k))):
        try:
            result = reduce_fn(key, grouped[key])
        except Exception as e:
            print(f"[reducer {idx}] error on key {key!r}: {e}", file=sys.stderr)
            raise
        out_records.extend(_flatten_result(key, result))

    # 4. Write this reducer's final output shard.
    out_path = f"{out_prefix}/part-{idx:05d}.jsonl"
    written = sfs.put_jsonl(out_bucket, out_path, out_records)
    print(f"[reducer {idx}] wrote {written} records -> {out_bucket}/{out_path}")


if __name__ == "__main__":
    try:
        main()
    except Exception:
        traceback.print_exc()
        sys.exit(1)
