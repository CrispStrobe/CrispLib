# SPDX-License-Identifier: MIT
from crisplib import crc16, popcount16

for high, low, expected in vectors:
    assert popcount16(high, low) == expected
for value in (256, -1, 4294967297, -4294967295, 10**80, -(10**80)):
    assert popcount16(value, 0) == popcount16(0, value) == -1
for value in (True, 0.5, "1", None):
    for high, low in ((value, 1), (1, value)):
        try:
            popcount16(high, low)
        except TypeError:
            continue
        raise AssertionError("accepted a non-integer")
crc = crc16(b"123456789")
assert crc == 0x29b1 and popcount16(crc >> 8, crc & 255) == 7
print("popcount16 OK")
