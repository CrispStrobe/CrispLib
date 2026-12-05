# SPDX-License-Identifier: MIT
from crisplib import (base64_encode, base64_decode_into, ini_lookup, hex_decode_into,
                      json_tokens, q8_mul_sat, sort_i16, lower_bound_i16, prng_next, crc16)

for name, source, expected in vectors:
    original = source[:]
    for binary in (source, tuple(source), bytes(source)):
        assert base64_encode(binary) == expected, name
    assert source == original, name

assert base64_encode(bytes([255]) * 49149) == "////" * 16383
for invalid, kind in [(bytes(49150), ValueError), ("A", TypeError), ([False], TypeError),
                      ([1.5], TypeError), ([256], ValueError), ([-1], ValueError)]:
    try:
        base64_encode(invalid)
    except kind:
        continue
    raise AssertionError("invalid input accepted")

hex_text = ini_lookup("[demo]\npayload=5B312C325D", "demo", "payload")
data = [0] * 5
assert hex_decode_into(hex_text, data) == 5
encoded = base64_encode(data)
decoded = [0] * 5
assert encoded == "WzEsMl0=" and base64_decode_into(encoded, decoded) == 5
count = json_tokens("".join(chr(b) for b in decoded), 3)
raw = q8_mul_sat(count * 256, 128)
values = [513, raw, -256]
sort_i16(values, 0, len(values))
position, found = lower_bound_i16(values, raw)
assert raw == 384 and found and position == 1
assert prng_next(position) == 171 and crc16([raw & 255]) == 28792
print("base64_encode OK")
