# SPDX-License-Identifier: MIT
from crisplib import ini_lookup, hex_decode_into, json_tokens, sort_i16, lower_bound_i16, prng_next, crc16

document = "; display settings\r\n[ui]\r\ncolor = blue\r\ncolor = green\r\n"
assert ini_lookup(document, "ui", "color", 4) == "blue"
assert ini_lookup(document, "ui", "color", 3) == -3
assert ini_lookup(document, "", "color") == -2
assert ini_lookup(document + "broken", "ui", "color") == -1
assert ini_lookup("x=", "", "x", 0) == ""
assert ini_lookup("x=", "", "y", 0) == -2
assert ini_lookup("x=1", "", "x\ny") == -1
assert ini_lookup("x=1", "\nx", "x") == -1
assert ini_lookup("x=\u2603", "", "x") == -1
assert ini_lookup("x=\x00", "", "x") == -1
assert ini_lookup("x=1", "", "x", 2**80) == -4
assert ini_lookup("x=" + "z"*122, "", "x") == "z"*122
assert ini_lookup("x=" + "z"*123, "", "x") == -4
for args in [(None, "", "x"), ("x=1", "", "x", True), ("x=1", 2, "x")]:
    try:
        ini_lookup(*args)
    except TypeError:
        pass
    else:
        raise AssertionError("expected TypeError")

hex_text = ini_lookup("[demo]\npayload=5B312C325D", "demo", "payload", 10)
data = [0] * 5
assert hex_decode_into(hex_text, data) == 5
count = json_tokens("".join(chr(b) for b in data), 3)
values = [count, 0, 1]
sort_i16(values, 0, 3)
assert count == 3 and lower_bound_i16(values, count) == (2, True)
assert prng_next(count) == 513 and crc16([count]) == 53651
print("ini OK")
