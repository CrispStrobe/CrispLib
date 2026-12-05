# SPDX-License-Identifier: MIT
from crisplib import crc16, hex_decode_into, json_token_field, json_tokens, lower_bound_i16, prng_next, sort_i16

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

nested = '{"names":["Ada"]}'
want_fields = [[1, 0, 17, 1], [3, 2, 7, 1], [2, 9, 16, 1], [3, 11, 14, 0]]
for i, fields in enumerate(want_fields):
    for field, expected in enumerate(fields):
        assert json_token_field(nested, i, field) == expected
start = json_token_field(nested, 3, 1)
end = json_token_field(nested, 3, 2)
assert nested[start:end] == "Ada"
for text, i, field, expected in [
    ("[]", 1, 0, -4), ("[]", -1, 0, -4), ("[]", 0, 4, -4),
    ("[]", 2 ** 80, 0, -4), ("[]", 0, -(2 ** 80), -4),
    ("[", 0, 0, -2), ("[}", 0, 0, -1), ("[" * 13, 0, 0, -3)]:
    assert json_token_field(text, i, field) == expected
try:
    json_token_field("[]", 0, True)
except TypeError:
    pass
else:
    raise AssertionError("expected TypeError")

data = [0] * 5
assert hex_decode_into("5B312C325D", data) == 5
count = json_tokens("".join(chr(b) for b in data), 3)
values = [count, 0, 1]
sort_i16(values, 0, 3)
assert count == 3 and lower_bound_i16(values, count) == (2, True)
assert prng_next(count) == 513 and crc16([count]) == 53651
print("json OK")
