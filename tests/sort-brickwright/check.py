# SPDX-License-Identifier: MIT
from crisplib import crc16, lower_bound_i16, sort_i16

for initial, first, limit, expected in vectors:
    values = list(initial)
    alias = values
    assert sort_i16(values, first, limit) is None
    assert alias == expected
large = list(range(32766, -1, -1))
sort_i16(large, 0, len(large))
assert large == list(range(32767))
for values, first, limit, error in (
    ([3, 1, 2], -1, 3, ValueError), ([3, 1, 2], 2, 1, ValueError),
    ([3, 1, 2], 0, 4, ValueError), ([3, 1, 2], 0, True, TypeError),
    ([3, 1, True], 0, 2, TypeError), ([3, 1, 0.5], 0, 2, TypeError),
    ([3, 1, -32769], 0, 2, ValueError), ([3, 1, 32768], 0, 2, ValueError),
    ([0] * 32768, 0, 0, ValueError), ((3, 1), 0, 2, TypeError)):
    before = list(values)
    try:
        sort_i16(values, first, limit)
    except error:
        assert list(values) == before
        continue
    raise AssertionError("invalid sort argument accepted")
readings = [9, -2, 6, -2]
sort_i16(readings, 0, len(readings))
assert readings == [-2, -2, 6, 9]
assert lower_bound_i16(readings, -2) == (0, True)
assert crc16([49]) == 51074
print("sort OK")
