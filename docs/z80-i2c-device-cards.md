# Individual 5 V I²C devices on Z80 / CP/M

In a build from the [Brickwright qualification branch](https://github.com/CrispStrobe/brickwright/tree/feat/crisplib-pico2-dedicated-i2c),
open **Circuit → Examples** and search for the part number. Choose **Z80**
and one of the five languages. Start the simulator and open the serial
console. Success prints `I2C OK` or `I2C-OK` in CrispLogo.

The 7.3728 MHz latch board uses CrispLib pin 14 for SCL and pin 15 for
SDA. The 74HC374 at port `$40` drives low-side bus sinks. The port `$41` buffer reads the lines. Use 4.7 kΩ pull-ups to the 5 V rail
and a shared ground. [Latch board wiring](z80-i2c-peripherals.md)

| Device API | Address | What the example does |
| --- | --- | --- |
| [PCF8574](circuit-api/pcf8574.md) | `0x20` | Write 251 to sink P2 and light the LED. The held P0 changes readback to 250. |
| [HD44780 16×2](circuit-api/hd44780.md) | `0x27` | Write HI on the first row and OK at column 3 on the second row through the PCF8574 backpack. |
| [DS3231](circuit-api/ds3231.md) | `0x68` | Reject seconds 60, set seconds to 12, and read the complete snapshot with a repeated START. |
| [MCP4725](circuit-api/mcp4725.md) | `0x61` | Write and read code 2048. The wired output measures about 2.5 V. |
| [AT24C02](circuit-api/at24c02.md) | `0x50` | Write and read byte 91 at offset 7. Check the write-cycle delay before reading. |

## Source examples

Each device reference documents its named functions, arguments, return values,
and example calls in all five languages. The LCD lesson sends whole strings.
ACK EM BASIC, CrispBASIC, Cowgol, and ACK Pascal use the named text function.
CrispLogo uses the LCD console and prints one string at each cursor position.

| Device | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| PCF8574 | [BASIC](../examples/circuit/z80-spi/pcf8574-ack.bas) | [BASIC](../examples/circuit/z80-spi/pcf8574.bas) | [Logo](../examples/circuit/z80-spi/pcf8574.lgo) | [Cowgol](../examples/circuit/z80-spi/pcf8574.cow) | [Pascal](../examples/circuit/z80-spi/pcf8574.p) |
| HD44780 16×2 | [BASIC](../examples/circuit/z80-spi/hd44780-ack.bas) | [BASIC](../examples/circuit/z80-spi/hd44780.bas) | [Logo](../examples/circuit/z80-spi/hd44780.lgo) | [Cowgol](../examples/circuit/z80-spi/hd44780.cow) | [Pascal](../examples/circuit/z80-spi/hd44780.p) |
| DS3231 | [BASIC](../examples/circuit/z80-spi/ds3231-ack.bas) | [BASIC](../examples/circuit/z80-spi/ds3231.bas) | [Logo](../examples/circuit/z80-spi/ds3231.lgo) | [Cowgol](../examples/circuit/z80-spi/ds3231.cow) | [Pascal](../examples/circuit/z80-spi/ds3231.p) |
| MCP4725 | [BASIC](../examples/circuit/z80-spi/mcp4725-ack.bas) | [BASIC](../examples/circuit/z80-spi/mcp4725.bas) | [Logo](../examples/circuit/z80-spi/mcp4725.lgo) | [Cowgol](../examples/circuit/z80-spi/mcp4725.cow) | [Pascal](../examples/circuit/z80-spi/mcp4725.p) |
| AT24C02 | [BASIC](../examples/circuit/z80-spi/at24c02-ack.bas) | [BASIC](../examples/circuit/z80-spi/at24c02.bas) | [Logo](../examples/circuit/z80-spi/at24c02.lgo) | [Cowgol](../examples/circuit/z80-spi/at24c02.cow) | [Pascal](../examples/circuit/z80-spi/at24c02.p) |

## Build and replay

Set up the [CP/M toolchain](z80-spi-sensors.md#build-and-replay), then
run the build from CrispLib with the device name. Each language produces
a separate COM image in the output directory.

```sh
tools/build-z80-circuit.sh pcf8574 /tmp/z80-pcf8574
```

From Brickwright, pass one of the language images to the verifier.
It compares two cold boots, makes the part refuse its address with the
bus still wired, and holds each line low in its own run. It checks the
5 V idle bus, that both low-side sinks turn off, and the behavior in the
table. Coverage is for the wired simulator.

```sh
node scripts/verify-crisplib-z80-i2c-device.mjs pcf8574 /tmp/z80-pcf8574/crispbasic.com
```

For an edited CrispBASIC program, open the matching circuit and choose
**Export CrispLib firmware project…** with the corresponding Z80/CP/M
profile. Build the extracted ZIP with `sh build.sh` and load
`build/crispbasic-result.json` into the same Code project.
[Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
