# SPDX-License-Identifier: MIT
from crisplib import ceil_div

for numerator, denominator, expected in vectors:
    assert ceil_div(numerator, denominator) == expected
for wide in (32768, -1, 2**32 + 1, 1 - 2**32, 10**80, -(10**80)):
    assert ceil_div(wide, 1) == -1 and ceil_div(1, wide) == -1
for value in (True, "1", 1.5, None):
    for args in ((value, 1), (1, value)):
        try:
            ceil_div(*args)
        except TypeError:
            continue
        raise AssertionError("accepted noninteger operand")
blocks = ceil_div(32767, 128)
assert blocks == 256 and ceil_div(blocks, 16) == 16
print("ceildiv OK")
