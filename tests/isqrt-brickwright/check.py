# SPDX-License-Identifier: MIT
from crisplib import isqrt

for value, root in vectors:
    assert isqrt(value) == root
for value in (32768, -32768, 2**32 + 4, 4 - 2**32, 10**80, -(10**80)):
    assert isqrt(value) == -1
for value in (True, "4", 2.5, None):
    try:
        isqrt(value)
    except TypeError:
        continue
    raise AssertionError("accepted a non-integer")
print("isqrt OK")
