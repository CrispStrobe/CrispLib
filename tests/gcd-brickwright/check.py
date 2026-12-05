# SPDX-License-Identifier: MIT
from crisplib import gcd, prng_next

for a, b, expected in vectors:
    assert gcd(a, b) == expected
    assert gcd(b, a) == expected
for value in (32768, 4294967297, -4294967295, 10**80, -(10**80)):
    assert gcd(1, value) == gcd(value, 1) == -1
for value in (True, 3.5, "1", None):
    for a, b in ((value, 1), (1, value)):
        try:
            gcd(a, b)
        except TypeError:
            continue
        raise AssertionError("invalid gcd operand accepted")
assert gcd(prng_next(1), 72) == 9
print("gcd OK")
