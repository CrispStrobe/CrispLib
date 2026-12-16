# CrispLib

CrispLib provides checksums, integer math, data formats, and peripheral
drivers. Use the C89 modules from desktop programs or firmware, or follow
the examples for Pascal, Cowgol, BASIC, Logo, and Brickwright.

## Circuit peripheral libraries

| I want to… | Boards and examples | Start here |
| --- | --- | --- |
| **Run a wired simulation** | Try an SSD1306 OLED, an L293D motor driver, or an I²C sensor | Open **Circuit → Examples** in Brickwright, choose a device, board, and language, then run it. [Device and wiring index](docs/circuit-api/README.md#device-reference) |
| **Use the ELEGOO kit in Arduino IDE** | Uno R3 sketches for LCD1602, chained MAX7219 displays, keypad, DHT11, and more | [Install the Arduino library](bindings/arduino/README.md) · [Wire a kit sketch](examples/circuit/elegoo-uno-kit/README.md) |
| **Build native kit examples** | Uno R3 and classic Nano programs in Pascal, CrispBASIC, ACK C, ACK EM BASIC, CrispLogo and Cowgol | [Board, device and language builds](docs/uno-kit-native.md) |
| **Run the kit from MicroPython or CircuitPython** | Raspberry Pi Pico examples for keypad, RGB LED, PIR, light, water, and sound | [Pico wiring and scripts](examples/circuit/elegoo-uno-kit/README.md#python-boards) |
| **Exchange nRF24L01+ packets** | Arduino and MicroPython support multiple pipes, ACK data and radio settings. ACK Pascal and CrispBASIC support fixed and variable packets on pipe 0. | [Wiring, examples and RF24 comparison](examples/circuit/nrf24/README.md) |
| **Build firmware for another board** | Pico, micro:bit V2, STM32, 8051, 65C02, and Z80/CP/M | [Board, peripheral, and language coverage](docs/circuit-platforms.md) · [Export CrispBASIC firmware](docs/circuit-api/README.md#export-a-crispbasic-firmware-project-from-brickwright) |
| **Control a Technic kit** | ESP32 controller bridge, handset contacts, and Mould King 4.0 examples | [Controller routes and wiring](examples/circuit/technic/README.md) |

## Try a checksum in C

From the repository root, save this as `example.c`. It computes the
CRC-16/CCITT-FALSE checksum of three bytes.

```c
#include <stdio.h>
#include <crisp/crc16.h>

int main(void)
{
    const cl_u8 data[] = {0x00, 0x80, 0xff};
    cl_u16 checksum;

    if (cl_crc16(data, sizeof data, &checksum) != CL_OK)
        return 1;
    printf("CRC-16: %04x\n", (unsigned)checksum);
    return 0;
}
```

```sh
cc -std=c89 -pedantic-errors -Iinclude example.c c/core/crc16.c -o example
./example
```

This prints `CRC-16: c9f4`. For incremental checksums and other language
examples, see the [CRC-16 API](docs/crc16.md).

## Find a software module

| What you need | API guides |
| --- | --- |
| Checksums | [CRC-8](docs/crc8.md), [CRC-16](docs/crc16.md) |
| Search and sort | [Binary search](docs/search.md), [Range sort](docs/sort.md) |
| Integer math | [Ceiling division](docs/ceildiv.md), [Integer square root](docs/isqrt.md), [GCD](docs/gcd.md), [Population count](docs/popcount16.md), [Q8.8 fixed point](docs/q8.md) |
| Dates and pseudorandom numbers | [Calendar](docs/calendar.md), [PRNG](docs/prng.md) |
| Byte and text formats | [Hex decode](docs/hex.md) and [encode](docs/hex_encode.md), [Base64 decode](docs/base64.md) and [encode](docs/base64_encode.md), [Packed BCD](docs/bcd_decode.md), [JSON](docs/json.md), [INI](docs/ini.md) |

The API guides include function signatures, input limits, and examples.
For compiler setup and a complete program, start with the guide for your language.

- [ACK Pascal, Modula-2, and ACK BASIC](docs/ack-crc16.md)
- [Cowgol](docs/cowgol.md)
- [CrispBASIC and CrispLogo](docs/basic-logo.md)
- [JavaScript and Python in Brickwright](docs/brickwright.md)

## Contributing

See the [development plan](PLAN.md) for open work, the [module catalog](abi/modules)
for test fixtures, and the [qualification reports](reports) for execution and
resource measurements.

## Licensing

CrispLib's original code is [MIT-licensed](LICENSE). Third-party code and
bindings retain their own [license notices](licenses/README.md).
