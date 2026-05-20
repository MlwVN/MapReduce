"""Example user reducer: classic word count.

A user's reducer.py must define a top-level `reduce(key, values)`. It can
either return a single value (the common case) or yield (key, value) tuples
for one-to-many reductions.
"""


def reduce(key, values):
    return sum(values)
