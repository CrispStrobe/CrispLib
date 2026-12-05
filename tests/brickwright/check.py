from crisplib import crc16, crc16_byte

print(crc16([]), crc16(b"123456789"), crc16([0, 128, 255]))
print(crc16([128, 255], crc16([0])), crc16_byte(65535, 49))
for data, state in (([], 65536), ([-1], 0), ([1.5], 0), ([True], 0)):
    try:
        crc16(data, state)
    except (ValueError, TypeError):
        continue
    raise AssertionError("Invalid CRC input accepted")
