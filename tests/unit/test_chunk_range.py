"""Tests for workers.mapper.chunk_range.

The mapper's input slicing is off-by-one-prone: N mappers have to cover
exactly [0, total_lines) with no gaps and no overlaps, even when
total_lines doesn't divide evenly by N.
"""
from workers.mapper import chunk_range


class TestEvenSplit:
    def test_divisible(self):
        # 10 lines across 2 mappers.
        assert chunk_range(10, 2, 0) == (0, 5)
        assert chunk_range(10, 2, 1) == (5, 10)

    def test_one_mapper_gets_everything(self):
        assert chunk_range(100, 1, 0) == (0, 100)


class TestUnevenSplit:
    def test_remainder_goes_to_early_mappers(self):
        # 10 lines across 3 mappers: first gets 4, next two get 3.
        assert chunk_range(10, 3, 0) == (0, 4)
        assert chunk_range(10, 3, 1) == (4, 7)
        assert chunk_range(10, 3, 2) == (7, 10)

    def test_remainder_goes_to_early_mappers_4way(self):
        # 11 lines across 4 mappers: 3, 3, 3, 2.
        assert chunk_range(11, 4, 0) == (0, 3)
        assert chunk_range(11, 4, 1) == (3, 6)
        assert chunk_range(11, 4, 2) == (6, 9)
        assert chunk_range(11, 4, 3) == (9, 11)


class TestCoverage:
    def _assert_full_coverage(self, total, n):
        """Every line appears in exactly one mapper's range."""
        seen = [0] * total
        for i in range(n):
            start, end = chunk_range(total, n, i)
            for line in range(start, end):
                seen[line] += 1
        assert all(s == 1 for s in seen), f"uneven coverage: {seen}"

    def test_full_coverage_various(self):
        for total, n in [(1, 1), (10, 3), (100, 7), (1000, 13), (5, 10)]:
            self._assert_full_coverage(total, n)

    def test_more_mappers_than_lines(self):
        # 3 lines across 5 mappers: first three get 1 line each,
        # last two get nothing.
        assert chunk_range(3, 5, 0) == (0, 1)
        assert chunk_range(3, 5, 1) == (1, 2)
        assert chunk_range(3, 5, 2) == (2, 3)
        assert chunk_range(3, 5, 3) == (3, 3)  # empty range
        assert chunk_range(3, 5, 4) == (3, 3)  # empty range

    def test_zero_lines(self):
        # Degenerate but shouldn't crash.
        for i in range(3):
            assert chunk_range(0, 3, i) == (0, 0)
