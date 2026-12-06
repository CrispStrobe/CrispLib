# SPDX-License-Identifier: MIT
from crisplib import bcd_decode

for packed, expected in vectors:
    assert bcd_decode(packed) == expected
decimal = [-1] * 256
for n in range(100):
    decimal[int(str(n), 16)] = n
for packed in range(len(decimal)):
    assert bcd_decode(packed) == decimal[packed]
for wide in (4294967297, -4294967295, 10**80, -(10**80)):
    assert bcd_decode(wide) == -1
for value in (True, 1.5, "42", None):
    try:
        bcd_decode(value)
    except TypeError:
        continue
    raise AssertionError("invalid BCD type accepted")
assert bcd_decode(0x23) * 60 + bcd_decode(0x59) == 1439
print("bcd_decode OK")
