# SPDX-License-Identifier: MIT
from crisplib import base64_decode_into, crc16, ini_lookup

for name, source, capacity, status, expected in base64_vectors:
    output = [73] * capacity
    want = expected + output[len(expected):]
    actual = 0
    try:
        written = base64_decode_into(source, output)
        assert written == len(expected), name
    except ValueError as error:
        actual = 2 if str(error) == "output is too short" else 1
    assert actual == status and output == want, name

maximum = [0] * 49149
assert base64_decode_into("////" * 16383, maximum) == len(maximum)
assert maximum == [255] * len(maximum)
for source, out, kind in [("A" * 65533, maximum, ValueError),
                          ("\u0141AAA", maximum, ValueError),
                          (42, maximum, TypeError), ("AAAA", (), TypeError)]:
    try:
        base64_decode_into(source, out)
    except kind:
        continue
    raise AssertionError("invalid argument accepted")

source = ini_lookup("[wire]\nvalue=AID/", "wire", "value")
payload = [17] * 3
assert base64_decode_into(source, payload) == 3
assert crc16(payload) == 51700
print("base64 OK")
