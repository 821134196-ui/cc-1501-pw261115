"""The demo query: shared by workers and the independent ground-truth verifier.

    SELECT part, row, a, b FROM t WHERE a % 100 < 50 AND b = 'tag_07'

Column `c` exists in the files but is never read: committed bytes_read should
be well below total file size, demonstrating column pruning.
"""

TAG = "tag_07"
NEEDED_COLUMNS = ["a", "b"]


def match_indices(a_vals, b_vals):
    tag = TAG
    return [
        i
        for i, (a, b) in enumerate(zip(a_vals, b_vals))
        if a % 100 < 50 and b == tag
    ]
