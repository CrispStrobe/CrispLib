# SPDX-License-Identifier: MIT
from crisplib import base64_decode_into, crc8_update

for state, octet, expected in vectors:
    assert crc8_update(state, octet) == expected, (state, octet)
for wide in [2**32 + 1, -(2**32), 2**85]:
    assert crc8_update(wide, 0) == -1 and crc8_update(0, wide) == -1
for invalid in [True, None, 0.5, "65"]:
    for args in [(invalid, 0), (0, invalid)]:
        try:
            crc8_update(*args)
        except TypeError:
            pass
        else:
            raise AssertionError("accepted invalid CRC-8 type")
data = [0] * 9
assert base64_decode_into("MTIzNDU2Nzg5", data) == 9
state = 0
for octet in data:
    state = crc8_update(state, octet)
assert state == 244 and crc8_update(state, state) == 0
print("crc8 OK")
