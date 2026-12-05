from crisplib import crc16, crc16_byte

print(crc16([]), crc16(b"123456789"), crc16([0, 128, 255]))
print(crc16([128, 255], crc16([0])), crc16_byte(65535, 49))
for data, state in (([], 65536), ([-1], 0), ([1.5], 0), ([True], 0)):
    try:
        crc16(data, state)
    except (ValueError, TypeError):
        continue
    raise AssertionError("Invalid CRC input accepted")

# The public builtin accepts Python iterables, including an iterator whose next
# element suspends. The independent private entry stays importable by name.
from _crisplib import crc16_byte as private_crc16_byte
from time import sleep
assert private_crc16_byte(65535, 49) == 51074
assert crc16(data=(n for n in [0, 128, 255]), state=65535) == 51700
assert crc16(data=iter([]), state=42) == 42
assert crc16(data=b"123456789") == 10673

def delayed_octets():
    yield 49
    sleep(0.001)
    yield 50
    yield 51

assert crc16(delayed_octets()) == crc16(b"123")
