# SPDX-License-Identifier: MIT
from crisplib import q8_mul_sat, ini_lookup, hex_decode_into, json_tokens, sort_i16, lower_bound_i16, prng_next, crc16

for a, b, raw in q8_vectors:
    assert q8_mul_sat(a, b) == raw, (a, b, raw)
for value, error in [(32768, ValueError), (-32769, ValueError), (2**85, ValueError),
                     (0.5, TypeError), (True, TypeError), ("256", TypeError), (None, TypeError)]:
    for args in [(value, 256), (256, value)]:
        try:
            q8_mul_sat(*args)
        except error:
            pass
        else:
            raise AssertionError("invalid Q8 operand accepted")

hex_text = ini_lookup("[demo]\npayload=5B312C325D", "demo", "payload")
data = [0] * 5
assert hex_decode_into(hex_text, data) == 5
count = json_tokens("".join(chr(b) for b in data), 3)
raw = q8_mul_sat(count * 256, 128)
values = [513, raw, -256]
sort_i16(values, 0, len(values))
position, found = lower_bound_i16(values, raw)
assert raw == 384 and found and position == 1
assert prng_next(position) == 171 and crc16([raw & 255]) == 28792
print("q8 OK")
