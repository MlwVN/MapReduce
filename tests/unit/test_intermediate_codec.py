"""Tests for common.intermediate_codec.

The codec reads MR_INTERMEDIATE_CODEC on every call, so tests just patch
the env around encode/decode invocations — no module reloads needed.

The msgpack tests are skipped if msgpack isn't installed in the test
environment, so the suite stays green on a vanilla install.
"""
import importlib.util
import os
from unittest.mock import patch

import pytest

import common.intermediate_codec as codec


SAMPLE = [
    {"key": "the", "value": 4},
    {"key": "fox", "value": 2},
    {"key": "jumps over", "value": 1},
    {"key": "unicode-ñ", "value": [1, 2, 3]},
    {"key": "", "value": None},  # edge: empty key + None value
]


def _with_codec(name: str):
    return patch.dict(os.environ, {"MR_INTERMEDIATE_CODEC": name})


class TestJsonl:
    def test_roundtrip(self):
        with _with_codec("jsonl"):
            encoded = codec.encode(SAMPLE)
            decoded = list(codec.decode(encoded))
        assert decoded == SAMPLE

    def test_empty_list(self):
        with _with_codec("jsonl"):
            assert list(codec.decode(codec.encode([]))) == []

    def test_jsonl_is_human_readable(self):
        with _with_codec("jsonl"):
            encoded = codec.encode(SAMPLE).decode("utf-8")
        assert '"the"' in encoded
        assert encoded.count("\n") == len(SAMPLE)


@pytest.mark.skipif(
    importlib.util.find_spec("msgpack") is None, reason="msgpack not installed"
)
class TestMsgpack:
    def test_roundtrip(self):
        with _with_codec("msgpack"):
            encoded = codec.encode(SAMPLE)
            decoded = list(codec.decode(encoded))
        assert decoded == SAMPLE

    def test_smaller_than_jsonl_for_typical_payload(self):
        records = [{"key": f"word-{i % 10}", "value": i} for i in range(1000)]
        with _with_codec("jsonl"):
            jsonl_size = len(codec.encode(records))
        with _with_codec("msgpack"):
            msgpack_size = len(codec.encode(records))
        # msgpack should win by at least 20% on this kind of input.
        # On the actual word-count payload (1000 records, 10 unique
        # short string keys, integer values) the observed reduction
        # is ~23%. The win is bigger on real data with longer keys
        # and nested values.
        assert msgpack_size < jsonl_size * 0.80, (
            f"msgpack {msgpack_size} not meaningfully smaller than jsonl {jsonl_size}"
        )

    def test_truncation_detected(self):
        with _with_codec("msgpack"):
            encoded = codec.encode(SAMPLE)
            with pytest.raises(ValueError, match="truncated"):
                list(codec.decode(encoded[:-5]))

    def test_default_unchanged_after_msgpack_call(self):
        """The default JSONL behavior isn't poisoned by tests that flip
        the env var temporarily."""
        with _with_codec("msgpack"):
            codec.encode(SAMPLE)
        # Outside the context, env is unset → default JSONL.
        encoded = codec.encode(SAMPLE)
        assert encoded.startswith(b'{"key"')
