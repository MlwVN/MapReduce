"""End-to-end test of the new mapper + reducer without K8s or MinIO.

Uses an in-memory SFSClient stand-in so we can exercise the full path:

    mapper slice -> user map() -> partition -> write to fake SFS
         ...
    reducer reads fake SFS -> merge -> user reduce() -> write output

This is the regression test that would have caught the old Grouper
bottleneck if we'd had it. It's also the canonical example of how the
mapper/reducer contract holds together end-to-end.
"""
import os
import sys
from collections import defaultdict
from typing import Any, Dict, List
from unittest.mock import patch

import pytest

# We have to import the worker modules AFTER patching env and SFSClient,
# because their main() reads env at call time. The module-level imports
# of SFSClient are what we need to intercept.
import common.sfs_client as sfs_client_mod
from common.partition import partition_for


class InMemorySFS:
    """Minimal stand-in for common.sfs_client.SFSClient.

    Only implements the methods the mapper/reducer actually call. Stored
    as a class attribute so the same instance is visible across the
    mapper and reducer runs in one test.
    """
    _store: Dict[tuple, str] = {}

    def __init__(self) -> None:
        pass

    def ensure_bucket(self, bucket: str) -> None:
        pass

    def get_text(self, bucket: str, obj: str) -> str:
        try:
            value = self._store[(bucket, obj)]
        except KeyError:
            raise FileNotFoundError(f"{bucket}/{obj}")
        if isinstance(value, bytes):
            return value.decode("utf-8")
        return value

    def get_bytes(self, bucket: str, obj: str) -> bytes:
        try:
            value = self._store[(bucket, obj)]
        except KeyError:
            raise FileNotFoundError(f"{bucket}/{obj}")
        if isinstance(value, str):
            return value.encode("utf-8")
        return value

    def put_text(self, bucket: str, obj: str, text: str) -> None:
        self._store[(bucket, obj)] = text

    def put_bytes(self, bucket: str, obj: str, data: bytes) -> None:
        self._store[(bucket, obj)] = data

    def put_jsonl(self, bucket: str, obj: str, records) -> int:
        import json
        lines = [json.dumps(r) for r in records]
        self._store[(bucket, obj)] = "\n".join(lines) + ("\n" if lines else "")
        return len(lines)

    def list_objects(self, bucket: str, prefix: str) -> List[str]:
        return sorted(
            obj for (b, obj) in self._store.keys()
            if b == bucket and obj.startswith(prefix)
        )

    @classmethod
    def reset(cls) -> None:
        cls._store = {}


WORD_COUNT_MAPPER = '''
import string
def map(key, value):
    for raw in value.split():
        word = raw.strip(string.punctuation).lower()
        if word:
            yield word, 1
'''

WORD_COUNT_REDUCER = '''
def reduce(key, values):
    return sum(values)
'''


INPUT_TEXT = """the quick brown fox
jumps over the lazy dog
the dog barks at the fox
the fox ignores the dog
"""


@pytest.fixture(autouse=True)
def reset_sfs_and_patch(monkeypatch):
    """Before every test: wipe the fake SFS and seed it with the input
    data + user scripts, then patch SFSClient → InMemorySFS everywhere
    the worker modules import it."""
    InMemorySFS.reset()
    fake = InMemorySFS()
    fake.put_text("data", "input.txt", INPUT_TEXT)
    fake.put_text("code", "mapper.py", WORD_COUNT_MAPPER)
    fake.put_text("code", "reducer.py", WORD_COUNT_REDUCER)

    # Patch SFSClient in every module that already imported it.
    import workers.mapper as mapper_mod
    import workers.reducer as reducer_mod
    monkeypatch.setattr(mapper_mod, "SFSClient", InMemorySFS)
    monkeypatch.setattr(reducer_mod, "SFSClient", InMemorySFS)
    yield


def _run_mapper(index: int, n_mappers: int, n_reducers: int) -> None:
    import workers.mapper as mapper_mod
    env = {
        "JOB_ID": "testjob",
        "MAPPER_INDEX": str(index),
        "NUM_MAPPERS": str(n_mappers),
        "NUM_REDUCERS": str(n_reducers),
        "INPUT_BUCKET": "data",
        "INPUT_PATH": "input.txt",
        "MAPPER_BUCKET": "code",
        "MAPPER_PATH": "mapper.py",
        "INTERMEDIATE_BUCKET": "inter",
    }
    with patch.dict(os.environ, env, clear=False):
        mapper_mod.main()


def _run_reducer(index: int) -> None:
    import workers.reducer as reducer_mod
    env = {
        "JOB_ID": "testjob",
        "REDUCER_INDEX": str(index),
        "INTERMEDIATE_BUCKET": "inter",
        "REDUCER_BUCKET": "code",
        "REDUCER_PATH": "reducer.py",
        "OUTPUT_BUCKET": "out",
        "OUTPUT_PATH": "results",
    }
    with patch.dict(os.environ, env, clear=False):
        reducer_mod.main()


def _collect_output(n_reducers: int) -> Dict[str, int]:
    import json
    fake = InMemorySFS()
    result: Dict[str, int] = {}
    for i in range(n_reducers):
        try:
            text = fake.get_text("out", f"results/part-{i:05d}.jsonl")
        except FileNotFoundError:
            continue
        for line in text.splitlines():
            if not line.strip():
                continue
            rec = json.loads(line)
            result[rec["key"]] = rec["value"]
    return result


def _expected_word_count(text: str) -> Dict[str, int]:
    import string
    counts: Dict[str, int] = defaultdict(int)
    for line in text.splitlines():
        for raw in line.split():
            word = raw.strip(string.punctuation).lower()
            if word:
                counts[word] += 1
    return dict(counts)


# ==================================================================== tests
class TestEndToEnd:
    def test_single_mapper_single_reducer(self):
        _run_mapper(0, n_mappers=1, n_reducers=1)
        _run_reducer(0)
        assert _collect_output(1) == _expected_word_count(INPUT_TEXT)

    def test_multiple_mappers_single_reducer(self):
        for i in range(3):
            _run_mapper(i, n_mappers=3, n_reducers=1)
        _run_reducer(0)
        assert _collect_output(1) == _expected_word_count(INPUT_TEXT)

    def test_multiple_mappers_multiple_reducers(self):
        # The real test: every reducer only sees keys that hash to its
        # partition, and collectively they cover everything.
        for i in range(3):
            _run_mapper(i, n_mappers=3, n_reducers=4)
        for j in range(4):
            _run_reducer(j)
        assert _collect_output(4) == _expected_word_count(INPUT_TEXT)

    def test_reducer_only_sees_its_own_partition(self):
        # Explicit check that the routing is correct: every key in
        # reducer i's output should satisfy partition_for(key, N) == i.
        import json
        for i in range(2):
            _run_mapper(i, n_mappers=2, n_reducers=3)
        for j in range(3):
            _run_reducer(j)
        fake = InMemorySFS()
        for j in range(3):
            try:
                text = fake.get_text("out", f"results/part-{j:05d}.jsonl")
            except FileNotFoundError:
                continue
            for line in text.splitlines():
                if not line.strip():
                    continue
                rec = json.loads(line)
                assert partition_for(rec["key"], 3) == j, (
                    f"key {rec['key']!r} landed in partition {j} but "
                    f"partition_for says {partition_for(rec['key'], 3)}"
                )

    def test_empty_partitions_are_fine(self):
        # Lots of reducers, few unique keys → some reducers will get
        # nothing. They should still complete cleanly.
        _run_mapper(0, n_mappers=1, n_reducers=20)
        for j in range(20):
            _run_reducer(j)
        assert _collect_output(20) == _expected_word_count(INPUT_TEXT)

    def test_combiner_reduces_intermediate_volume(self):
        """Combiner runs the reducer logic locally inside each mapper.
        For sum-style reductions this collapses duplicate keys before
        they hit the wire, and the final result is unchanged."""
        WORD_COUNT_COMBINER = "def combine(key, values):\n    return sum(values)\n"
        fake = InMemorySFS()
        fake.put_text("code", "combiner.py", WORD_COUNT_COMBINER)

        env_extra = {"COMBINER_BUCKET": "code", "COMBINER_PATH": "combiner.py"}
        import workers.mapper as mapper_mod
        for i in range(2):
            env = {
                "JOB_ID": "testjob", "MAPPER_INDEX": str(i),
                "NUM_MAPPERS": "2", "NUM_REDUCERS": "2",
                "INPUT_BUCKET": "data", "INPUT_PATH": "input.txt",
                "MAPPER_BUCKET": "code", "MAPPER_PATH": "mapper.py",
                "INTERMEDIATE_BUCKET": "inter",
                **env_extra,
            }
            with patch.dict(os.environ, env, clear=False):
                mapper_mod.main()
        for j in range(2):
            _run_reducer(j)

        # Final result identical with or without combiner.
        assert _collect_output(2) == _expected_word_count(INPUT_TEXT)

        # And the intermediate files genuinely have fewer rows than
        # without the combiner. The combiner output for each mapper
        # contains at most one record per key (it's grouped). Without
        # the combiner, mapper 1 emits 11 records; with the combiner
        # it emits 6. We assert the per-mapper collapse here.
        import json
        per_mapper_counts = {}
        for obj in fake.list_objects("inter", "jobs/testjob/intermediate/"):
            # Object name: jobs/testjob/intermediate/partition-NNNNN/mapper-MMMMM.jsonl
            mapper_id = obj.rsplit("/", 1)[-1]
            n = sum(
                1 for line in fake.get_text("inter", obj).splitlines()
                if line.strip()
            )
            per_mapper_counts.setdefault(mapper_id, 0)
            per_mapper_counts[mapper_id] += n
        # Mapper 1 processes "the dog barks at the fox\nthe fox ignores
        # the dog" — 11 emitted records, "the" appears 4 times so the
        # combiner collapses them to one. Total combined output ≤ 8.
        assert per_mapper_counts["mapper-00001.jsonl"] <= 8, (
            f"combiner failed to reduce mapper 1 output: {per_mapper_counts}"
        )


class TestResumeIdempotence:
    def test_rerunning_mapper_is_idempotent(self):
        # A restarted mapper pod should overwrite its own output with the
        # same content, not duplicate records.
        _run_mapper(0, n_mappers=1, n_reducers=2)
        _run_mapper(0, n_mappers=1, n_reducers=2)  # run again
        _run_reducer(0)
        _run_reducer(1)
        assert _collect_output(2) == _expected_word_count(INPUT_TEXT)


@pytest.mark.skipif(
    __import__("importlib.util").util.find_spec("msgpack") is None,
    reason="msgpack not installed",
)
class TestMsgpackCodec:
    """End-to-end pipeline with MR_INTERMEDIATE_CODEC=msgpack.

    This is the test that proves the codec wiring actually works across
    mapper -> SFS -> reducer. If the mapper writes msgpack but the
    reducer tries to JSON-parse it (or vice versa), the assertion below
    catches it loudly.
    """
    def test_full_pipeline_with_msgpack(self):
        with patch.dict(os.environ, {"MR_INTERMEDIATE_CODEC": "msgpack"}):
            for i in range(3):
                _run_mapper(i, n_mappers=3, n_reducers=4)
            for j in range(4):
                _run_reducer(j)
            # Output is collected via reducer's writes which go through
            # put_jsonl (NOT the codec) — so the final files are still
            # JSONL even with msgpack intermediate. This is intentional:
            # only the high-volume intermediate stage uses the binary
            # codec; user-visible outputs stay debuggable.
            assert _collect_output(4) == _expected_word_count(INPUT_TEXT)

        # Verify the intermediate files actually ARE binary msgpack and
        # not JSONL. JSONL records start with '{"key"' (utf-8 bytes
        # 0x7b 0x22 0x6b 0x65 0x79); msgpack with our 4-byte length
        # prefix starts with 0x00 0x00 0x00 ... and the first key byte
        # is the msgpack map header (0x82 = fixmap2).
        import workers.mapper as mapper_mod
        fake = mapper_mod.SFSClient()
        any_intermediate = next(
            iter(fake.list_objects("inter", "jobs/testjob/intermediate/")), None
        )
        assert any_intermediate is not None
        raw = fake.get_bytes("inter", any_intermediate)
        assert not raw.startswith(b'{"key"'), (
            "intermediate file is JSONL but codec was set to msgpack — "
            "wiring is broken"
        )


class TestPreSplitMode:
    """End-to-end pipeline with INPUT_CHUNK_PREFIX set, simulating the
    Manager having pre-split the input into N chunks at job-creation
    time. The mapper should pull only its own chunk and skip the
    download-and-slice path entirely.
    """
    def test_full_pipeline_with_presplit(self):
        # Pre-populate the fake SFS with one chunk per mapper, the way
        # the Manager's _presplit_input would have done.
        from services.manager.splitter import chunk_lines
        fake = InMemorySFS()
        chunks = chunk_lines(INPUT_TEXT, 3)
        for i, chunk in enumerate(chunks):
            fake.put_text("data", f"chunks/testjob/chunk-{i:05d}", chunk)

        # Run all mappers with INPUT_CHUNK_PREFIX set.
        import workers.mapper as mapper_mod
        for i in range(3):
            env = {
                "JOB_ID": "testjob", "MAPPER_INDEX": str(i),
                "NUM_MAPPERS": "3", "NUM_REDUCERS": "2",
                "INPUT_BUCKET": "data", "INPUT_PATH": "input.txt",
                "INPUT_CHUNK_PREFIX": "chunks/testjob",  # NEW
                "MAPPER_BUCKET": "code", "MAPPER_PATH": "mapper.py",
                "INTERMEDIATE_BUCKET": "inter",
            }
            with patch.dict(os.environ, env, clear=False):
                mapper_mod.main()
        for j in range(2):
            _run_reducer(j)

        # Same answer as the legacy path — pre-split is supposed to be
        # invisible to the user.
        assert _collect_output(2) == _expected_word_count(INPUT_TEXT)

    def test_presplit_chunks_match_legacy_distribution(self):
        """Pre-split chunks must produce the same per-mapper line
        distribution as the legacy chunk_range slicing. Without this
        invariant, switching modes would change which mapper sees which
        record, which would change which reducer sees which key, which
        would change the per-reducer output shards (even though the
        total output is identical)."""
        from services.manager.splitter import chunk_lines
        from workers.mapper import chunk_range

        chunks = chunk_lines(INPUT_TEXT, 3)
        legacy_lines = INPUT_TEXT.splitlines(keepends=True)

        for i in range(3):
            start, end = chunk_range(len(legacy_lines), 3, i)
            legacy_slice = "".join(legacy_lines[start:end])
            assert chunks[i] == legacy_slice
