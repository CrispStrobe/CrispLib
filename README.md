# CrispLib

CrispLib is a collection of small libraries for checksums, integer math, data
formats, and hardware peripherals. Use the C89 modules in desktop programs
or firmware, or use the language bindings in Pascal, Cowgol, BASIC, Logo, and
Brickwright. Most software modules also have standalone Pascal implementations.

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

## Circuit peripheral libraries

In [Brickwright](https://github.com/CrispStrobe/brickwright), open **Circuit →
Examples**, search for a device such as **SSD1306** or **L293D**, choose a board
and language, then run the example. The example opens with a wired circuit and
a program you can try in the simulator.

- [Find a peripheral, its wiring, and its API](docs/circuit-api/README.md#device-reference)
- [Choose a board and find build instructions](docs/circuit-platforms.md)
- [Wire and run the shift-register and display workbench](docs/shift-registers-workbench.md)
- [Wire and run the GPIO and motor workbench on ten boards](docs/gpio-motor-workbench.md)
- Run the combined workbenches on Pico or Pico 2. [5 V I²C peripherals](docs/pico-i2c.md) · [SPI and I²C peripherals](docs/pico-spi-sensors.md) · [I²C sensor snapshots](docs/i2c-sensor-snapshots.md#use-the-examples)
- [Run the combined I²C and SPI workbenches on the 65C02](docs/w65c22-i2c-workbenches.md)
- [Run the combined I²C and SPI workbenches on STC89](docs/stc89-i2c-workbenches.md)
- [Practice I²C bus recovery with PCF8574 on ten boards](docs/i2c-bus-recovery.md)
- [Stop an active peripheral on Uno or Nano](docs/avr-peripheral-stop.md)
- [Stop an active peripheral on Pico or Pico 2](docs/pico-peripheral-stop.md)
- [Stop an active peripheral on STM32F030 or STM32G030](docs/stm32-peripheral-stop.md)
- [Stop an active peripheral on micro:bit V2](docs/microbit-peripheral-stop.md)
- [Stop an active peripheral on STC89C52RC](docs/stc89-peripheral-stop.md)
- [Stop an active peripheral on 65C02 or Z80/CP/M](docs/retro-peripheral-stop.md)
- [Try the combined shift-register, display, and TMP36 example on STC89](docs/stc89-gpio-peripherals.md#combined-digital-and-analog-workbench)
- [Export, rebuild, and reload CrispBASIC firmware](docs/circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)

## Contributing

See the [development plan](PLAN.md) for open work, the [module catalog](abi/modules)
for test fixtures, and the [qualification reports](reports) for execution and
resource measurements.

## Licensing

CrispLib's original code is [MIT-licensed](LICENSE). Third-party code and
bindings retain their own [license notices](licenses/README.md).
