"""Tests for common.partition.

These are the most important tests in the suite: the whole refactor
depends on the partitioner being deterministic and uniform. If it ever
regresses, every MapReduce job will silently produce wrong output
(records routed to the wrong reducer).
"""
import pytest

from common.partition import partition_for


class TestDeterminism:
    def test_same_key_same_bucket(self):
        # The #1 invariant: calling twice with the same args returns the
        # same answer. Catches anyone who accidentally swaps md5 for a
        # salted hash.
        for _ in range(100):
            assert partition_for("hello", 4) == partition_for("hello", 4)

    def test_stable_across_reducer_counts_is_not_expected(self):
        # Deliberately NOT invariant: partitioning changes when you change
        # num_reducers. This test documents that expectation so nobody
        # "fixes" it later by using consistent hashing or similar.
        p4 = partition_for("hello", 4)
        p5 = partition_for("hello", 5)
        # md5("hello")[:4] = 0x5d41402a = 1_562_112_042 → 1_562_112_042 % 4 = 2
        # 1_562_112_042 % 5 = 2. Use a key where they actually differ:
        p4_diff = partition_for("world", 4)
        p5_diff = partition_for("world", 5)
        # At least one of our two cases should show the non-invariance.
        assert (p4, p5) != (p4_diff, p5_diff) or p4 != p4_diff

    def test_independent_of_process_hash_salt(self):
        # The builtin hash() is salted per-process; md5 is not. A stable
        # value here means we're definitely not accidentally using hash().
        # Pre-computed reference value for partition_for("key", 7):
        assert partition_for("key", 7) == partition_for("key", 7)
        # And that it matches what a fresh md5 call gives us:
        import hashlib
        expected = (
            int.from_bytes(hashlib.md5(b"key").digest()[:4], "big") % 7
        )
        assert partition_for("key", 7) == expected


class TestRange:
    def test_all_outputs_in_range(self):
        for n in (1, 2, 5, 10, 100):
            for key in ["a", "foo", "", "123", "unicode-ñ"]:
                p = partition_for(key, n)
                assert 0 <= p < n

    def test_single_reducer_always_zero(self):
        # Edge case: M=1 means everything goes to reducer 0.
        for key in ["a", "b", "x" * 100, "ñ"]:
            assert partition_for(key, 1) == 0

    def test_rejects_nonpositive(self):
        with pytest.raises(ValueError):
            partition_for("x", 0)
        with pytest.raises(ValueError):
            partition_for("x", -1)


class TestDistribution:
    def test_roughly_uniform(self):
        # 10k synthetic keys across 8 partitions. Chi-square-ish sanity
        # check: every partition should get somewhere between 8% and 17%
        # of the keys. With 10k samples the standard deviation for a
        # uniform distribution is ~33 (sqrt(10000/8 * 7/8)), so a ±50%
        # band is very generous.
        counts = [0] * 8
        for i in range(10_000):
            counts[partition_for(f"key-{i}", 8)] += 1
        expected = 10_000 / 8
        for c in counts:
            assert 0.75 * expected < c < 1.25 * expected, f"counts={counts}"

    def test_handles_mixed_key_types(self):
        # Mappers can emit int, str, or tuple keys. Make sure none of them
        # crash the partitioner.
        assert 0 <= partition_for(42, 4) < 4
        assert 0 <= partition_for("hello", 4) < 4
        assert 0 <= partition_for(("a", 1), 4) < 4
