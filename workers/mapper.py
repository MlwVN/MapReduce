"""Mapper worker — runs inside a `mapper-{job_id}-{index}` K8s Job.

Reads its assigned slice of the input file from SFS, pulls the user's
mapper.py, runs it over each line of the slice, hash-partitions the output
into NUM_REDUCERS buckets, and writes ONE FILE PER PARTITION back to SFS.

Object layout:
  jobs/{job_id}/intermediate/partition-{PI:05d}/mapper-{MI:05d}.jsonl

This layout puts all records for a given partition under the same prefix,
so reducer PI can list `partition-{PI}/` and get every file it needs in
one call.

Required env vars (set by master/k8s_jobs.py::build_mapper_job):

    JOB_ID               MAPPER_BUCKET
    MAPPER_INDEX         MAPPER_PATH
    NUM_MAPPERS          INTERMEDIATE_BUCKET
    NUM_REDUCERS         (NEW — needed for partitioning)
    INPUT_BUCKET
    INPUT_PATH
"""
import os
import sys
import traceback
from typing import Any, Dict, List

from common.partition import partition_for
from common.sfs_client import SFSClient
from common.user_script import load_mapper


def chunk_range(total_lines: int, num_mappers: int, index: int) -> tuple[int, int]:
    """Split `total_lines` evenly across `num_mappers`; return [start, end)."""
    per = total_lines // num_mappers
    rem = total_lines % num_mappers
    start = index * per + min(index, rem)
    end = start + per + (1 if index < rem else 0)
    return start, end


def main() -> None:
    job_id = os.environ["JOB_ID"]
    idx = int(os.environ["MAPPER_INDEX"])
    n_mappers = int(os.environ["NUM_MAPPERS"])
    n_reducers = int(os.environ["NUM_REDUCERS"])

    input_bucket = os.environ["INPUT_BUCKET"]
    input_path = os.environ["INPUT_PATH"]
    mapper_bucket = os.environ["MAPPER_BUCKET"]
    mapper_path = os.environ["MAPPER_PATH"]
    inter_bucket = os.environ["INTERMEDIATE_BUCKET"]

    sfs = SFSClient()
    sfs.ensure_bucket(inter_bucket)

    # 1. Pull user mapper code and compile it.
    mapper_src = sfs.get_text(mapper_bucket, mapper_path)
    map_fn = load_mapper(mapper_src)

    # 2. Pull this mapper's input lines.
    #
    # Two paths:
    #   a) Pre-split mode (NEW): the Manager wrote N line-aligned chunks
    #      at job creation time under INPUT_CHUNK_PREFIX/chunk-{idx}.
    #      We pull just our chunk — total wire traffic across the
    #      cluster is ~input_size, not N×input_size.
    #   b) Legacy mode: download the whole input, slice by line range.
    #      Triggered when INPUT_CHUNK_PREFIX is empty (Manager couldn't
    #      pre-split, or the job was created before this feature).
    chunk_prefix = os.environ.get("INPUT_CHUNK_PREFIX", "")
    if chunk_prefix:
        chunk_obj = f"{chunk_prefix}/chunk-{idx:05d}"
        text = sfs.get_text(input_bucket, chunk_obj)
        lines = text.splitlines()
        start = 0  # within-chunk line numbers; the user's `key` is the
        end = len(lines)  # offset into THIS chunk, not the global file.
        print(
            f"[mapper {idx}/{n_mappers}] pre-split mode: "
            f"processing {len(lines)} lines from {chunk_obj}"
        )
    else:
        text = sfs.get_text(input_bucket, input_path)
        lines = text.splitlines()
        start, end = chunk_range(len(lines), n_mappers, idx)
        print(
            f"[mapper {idx}/{n_mappers}] legacy mode: "
            f"processing lines [{start}, {end}) of {len(lines)}"
        )

    # 3. Apply the user function, bucketing emitted records by partition.
    #    This is the whole point of the refactor: instead of emitting one
    #    big file and making a Grouper pod shuffle everything, we do the
    #    hash partition inline.
    buckets: Dict[int, List[dict]] = {i: [] for i in range(n_reducers)}
    emitted = 0
    for lineno in range(start, end):
        line = lines[lineno]
        try:
            for k, v in map_fn(lineno, line):
                p = partition_for(k, n_reducers)
                buckets[p].append({"key": k, "value": v})
                emitted += 1
        except Exception as e:
            # Fail the whole job rather than silently drop bad records.
            print(f"[mapper {idx}] error on line {lineno}: {e}", file=sys.stderr)
            raise

    # 3b. OPTIONAL COMBINER. If the job config supplied COMBINER_PATH, run
    #     it across each partition's records before writing them out. This
    #     is the user's reducer logic applied locally to one mapper's
    #     output, which collapses associative reductions (sum, count, max)
    #     by 90%+ and shrinks intermediate I/O accordingly.
    #
    #     Contract: combiner.py defines `combine(key, values) -> value`,
    #     same shape as reduce(). Output records are still {"key", "value"}
    #     so the reducer can't tell whether records were combined or not.
    combiner_path = os.environ.get("COMBINER_PATH", "")
    combiner_bucket = os.environ.get("COMBINER_BUCKET", "")
    if combiner_path and combiner_bucket:
        from common.user_script import _load_module
        src = sfs.get_text(combiner_bucket, combiner_path)
        mod = _load_module(src, "user_combiner")
        if not hasattr(mod, "combine"):
            raise AttributeError("combiner.py must define `combine(key, values)`")
        combine_fn = mod.combine

        before = sum(len(b) for b in buckets.values())
        for p, records in buckets.items():
            grouped: Dict[Any, List[Any]] = {}
            for rec in records:
                grouped.setdefault(rec["key"], []).append(rec["value"])
            buckets[p] = [
                {"key": k, "value": combine_fn(k, vs)} for k, vs in grouped.items()
            ]
        after = sum(len(b) for b in buckets.values())
        print(
            f"[mapper {idx}] combiner: {before} -> {after} records "
            f"({100 * (before - after) / max(before, 1):.0f}% reduction)"
        )

    # 4. Write one file per (partition, this-mapper). ALWAYS write all M
    #    files, even empty ones, so the reducer's list_objects() sees a
    #    complete set — otherwise a reducer can't distinguish "mapper
    #    emitted nothing for my partition" from "mapper is still running".
    #    With deterministic object names a restarted mapper pod overwrites
    #    its own previous output.
    #
    #    Encoding goes through common.intermediate_codec which honors the
    #    MR_INTERMEDIATE_CODEC env var. Default is JSONL (debuggable);
    #    set MR_INTERMEDIATE_CODEC=msgpack on the mapper Job spec to
    #    switch to length-prefixed msgpack on the wire. The reducer reads
    #    via the same codec module so they always agree.
    from common.intermediate_codec import encode as codec_encode
    for p, records in buckets.items():
        out_path = f"jobs/{job_id}/intermediate/partition-{p:05d}/mapper-{idx:05d}.jsonl"
        sfs.put_bytes(inter_bucket, out_path, codec_encode(records))

    print(
        f"[mapper {idx}] emitted {emitted} records across {n_reducers} partitions "
        f"(sizes: {[len(buckets[i]) for i in range(n_reducers)]})"
    )


if __name__ == "__main__":
    try:
        main()
    except Exception:
        traceback.print_exc()
        sys.exit(1)
