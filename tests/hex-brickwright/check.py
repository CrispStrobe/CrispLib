# SPDX-License-Identifier: MIT
from crisplib import crc16, hex_decode_into, lower_bound_i16, prng_next, sort_i16

for name, source, capacity, status, expected in hex_vectors:
    output = [73] * capacity
    want = expected + output[len(expected):]
    actual = 0
    try:
        written = hex_decode_into(source, output)
        assert written == len(expected), name
    except ValueError as error:
        actual = 2 if str(error) == "output is too short" else 1
    assert actual == status and output == want, name

maximum = [0] * 32767
assert hex_decode_into("fE" * len(maximum), maximum) == len(maximum)
assert maximum == [254] * len(maximum)
for source, out, kind in [("AA" * 32768, maximum, ValueError),
                          ("\u0130F", maximum, ValueError),
                          (42, maximum, TypeError), ("00", (1,), TypeError)]:
    try:
        hex_decode_into(source, out)
    except kind:
        continue
    raise AssertionError("invalid argument accepted")

data = [0] * 4
assert hex_decode_into("0100FF80", data) == 4
values = list(data)
sort_i16(values, 0, len(values))
assert lower_bound_i16(values, 128) == (2, True)
assert prng_next(values[1]) == 171
assert crc16(data) == 24579
print("hex OK")
