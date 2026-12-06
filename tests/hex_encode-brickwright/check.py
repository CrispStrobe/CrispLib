# SPDX-License-Identifier: MIT
from crisplib import hex_decode_into, hex_encode

for name, source, expected in vectors:
    original = source[:]
    for binary in (source, tuple(source), bytes(source)):
        assert hex_encode(binary) == expected, name
    assert source == original, name

data = list(range(256))
text = hex_encode(data)
assert text == "".join("%02x" % octet for octet in data)
decoded = [0] * 256
assert hex_decode_into(text, decoded) == 256 and decoded == data
assert hex_encode(bytes([205]) * 32767) == "cd" * 32767
for invalid, kind in [(bytes(32768), ValueError), ("01", TypeError), ([True], TypeError),
                      ([1.5], TypeError), ([256], ValueError), ([-1], ValueError)]:
    try:
        hex_encode(invalid)
    except kind:
        continue
    raise AssertionError("invalid input accepted")
print("hex_encode OK")
