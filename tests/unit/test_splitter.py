"""Tests for services.manager.splitter.

Pure-function tests; no SFS, no Manager. The splitter must produce the
same line distribution as workers.mapper.chunk_range so pre-split and
legacy modes give byte-identical mapper inputs.
"""
import pytest

from services.manager.splitter import chunk_lines
from workers.mapper import chunk_range


def _full_text_via_chunk_range(text: str, num_chunks: int) -> list[str]:
    """Reference implementation: simulate the legacy mapper slicing
    against `text` and return what each mapper would have processed."""
    lines = text.splitlines(keepends=True)
    out = []
    for i in range(num_chunks):
        start, end = chunk_range(len(lines), num_chunks, i)
        out.append("".join(lines[start:end]))
    return out


SAMPLE = "alpha\nbeta\ngamma\ndelta\nepsilon\nzeta\neta\ntheta\niota\nkappa\n"


class TestChunkLines:
    def test_matches_chunk_range(self):
        # The whole point: pre-split chunks are identical to what the
        # legacy mapper would have sliced for the same N.
        for n in (1, 2, 3, 5, 7, 10, 11):
            assert chunk_lines(SAMPLE, n) == _full_text_via_chunk_range(SAMPLE, n)

    def test_chunks_concatenate_to_original(self):
        for n in (1, 2, 5, 10):
            chunks = chunk_lines(SAMPLE, n)
            assert "".join(chunks) == SAMPLE

    def test_more_chunks_than_lines_pads_with_empty(self):
        # 10 lines, 15 chunks → first 10 each get 1 line, last 5 are empty.
        chunks = chunk_lines(SAMPLE, 15)
        assert len(chunks) == 15
        non_empty = [c for c in chunks if c]
        assert len(non_empty) == 10
        # Empty chunks are still strings, not None.
        assert all(isinstance(c, str) for c in chunks)

    def test_single_chunk_is_whole_input(self):
        assert chunk_lines(SAMPLE, 1) == [SAMPLE]

    def test_empty_input(self):
        chunks = chunk_lines("", 4)
        assert chunks == ["", "", "", ""]

    def test_input_without_trailing_newline(self):
        # Important: splitlines(keepends=True) preserves whatever line
        # endings exist, so a final unterminated line is kept verbatim.
        text = "a\nb\nc"
        chunks = chunk_lines(text, 3)
        assert "".join(chunks) == text

    def test_rejects_zero_chunks(self):
        with pytest.raises(ValueError):
            chunk_lines("hello", 0)

    def test_rejects_negative_chunks(self):
        with pytest.raises(ValueError):
            chunk_lines("hello", -1)
