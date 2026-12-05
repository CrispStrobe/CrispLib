# SPDX-License-Identifier: MIT
from crisplib import crc16, hex_decode_into, json_tokens, lower_bound_i16, prng_next, sort_i16

for name, text, capacity, expected in json_vectors:
    assert json_tokens(text, capacity) == expected, name

assert json_tokens(" " * 125 + "[]", 1) == 1
assert json_tokens(" " * 126 + "[]", 1) == -4
assert json_tokens('["\u0100"]', 2) == -1
assert json_tokens("[]", 2 ** 80 + 1) == -4
assert json_tokens("[]", -(2 ** 80)) == -4

for text, capacity in [(12, 1), ("[]", True), ("[]", 1.5), ("[]", None)]:
    try:
        json_tokens(text, capacity)
    except TypeError:
        continue
    raise AssertionError("expected TypeError")

data = [0] * 5
assert hex_decode_into("5B312C325D", data) == 5
count = json_tokens("".join(chr(b) for b in data), 3)
values = [count, 0, 1]
sort_i16(values, 0, 3)
assert count == 3 and lower_bound_i16(values, count) == (2, True)
assert prng_next(count) == 513 and crc16([count]) == 53651
print("json OK")
