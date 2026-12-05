# SPDX-License-Identifier: MIT
from crisplib import crc16, lower_bound_i16, prng_next, sort_i16

for seed, expected in vectors:
    assert prng_next(seed) == expected
for seed in (4294967297, -4294967295, 10**80, -(10**80)):
    assert prng_next(seed) == 0
for seed in (False, 3.5, "1", None):
    try:
        prng_next(seed)
    except TypeError:
        continue
    raise AssertionError("invalid seed type accepted")

state = 1
samples = []
for i in range(4):
    state = prng_next(state)
    samples.append(state)
assert prng_next(1) == 171
assert samples == [171, 29241, 5826, 27638]
sort_i16(samples, 0, len(samples))
assert lower_bound_i16(samples, 5826) == (1, True)
assert crc16([n % 256 for n in samples]) == 9763
print("prng OK")
