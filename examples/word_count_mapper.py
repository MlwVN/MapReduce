"""Example user mapper: classic word count.

A user's mapper.py must define a top-level `map(key, value)` that yields
(key, value) tuples. For line-oriented input, `key` is the line number and
`value` is the line text.
"""
import string


def map(key, value):
    for raw in value.split():
        word = raw.strip(string.punctuation).lower()
        if word:
            yield word, 1
