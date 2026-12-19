# Individual 5 V I²C devices on the 65C02 / W65C22

In a build from the [CrispWright qualification branch](https://github.com/CrispStrobe/crispwright/tree/feat/crisplib-pico2-dedicated-i2c),
open **Circuit → Examples** and search for the part number. Choose **6502 Breadboard**
and one of the five languages. Start the simulator and open the serial
console. Success prints `I2C OK` or `I2C-OK` in CrispLogo.

CrispLib pin 14 is W65C22 PB6 (SCL). Pin 15 is PB7 (SDA).
Fit a 4.7 kΩ pull-up to 5 V on each line and share ground.
[W65C22 bus wiring](w65c22-i2c.md)

CrispBASIC, CrispLogo, and Cowgol run with the VIA at `$6000` and the
ACIA at `$5000` on Eater. ACK EM BASIC and ACK Pascal use the G-Pascal
VIA at `$7FF0` and the PA1 serial output. CrispWright chooses the memory
map when you select a language.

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
| PCF8574 | [BASIC](../examples/circuit/via-i2c/pcf8574-ack.bas) | [BASIC](../examples/circuit/via-i2c/pcf8574.bas) | [Logo](../examples/circuit/via-i2c/pcf8574.lgo) | [Cowgol](../examples/circuit/via-i2c/pcf8574.cow) | [Pascal](../examples/circuit/via-i2c/pcf8574.p) |
| HD44780 16×2 | [BASIC](../examples/circuit/via-i2c/hd44780-ack.bas) | [BASIC](../examples/circuit/via-i2c/hd44780.bas) | [Logo](../examples/circuit/via-i2c/hd44780.lgo) | [Cowgol](../examples/circuit/via-i2c/hd44780.cow) | [Pascal](../examples/circuit/via-i2c/hd44780.p) |
| DS3231 | [BASIC](../examples/circuit/via-i2c/ds3231-ack.bas) | [BASIC](../examples/circuit/via-i2c/ds3231.bas) | [Logo](../examples/circuit/via-i2c/ds3231.lgo) | [Cowgol](../examples/circuit/via-i2c/ds3231.cow) | [Pascal](../examples/circuit/via-i2c/ds3231.p) |
| MCP4725 | [BASIC](../examples/circuit/via-i2c/mcp4725-ack.bas) | [BASIC](../examples/circuit/via-i2c/mcp4725.bas) | [Logo](../examples/circuit/via-i2c/mcp4725.lgo) | [Cowgol](../examples/circuit/via-i2c/mcp4725.cow) | [Pascal](../examples/circuit/via-i2c/mcp4725.p) |
| AT24C02 | [BASIC](../examples/circuit/via-i2c/at24c02-ack.bas) | [BASIC](../examples/circuit/via-i2c/at24c02.bas) | [Logo](../examples/circuit/via-i2c/at24c02.lgo) | [Cowgol](../examples/circuit/via-i2c/at24c02.cow) | [Pascal](../examples/circuit/via-i2c/at24c02.p) |

## Build and replay

Set up the [65C02 toolchain](w65c22-i2c.md#build-and-replay), then
run the build from CrispLib with the device name. Each language produces
a separate 32 KiB ROM in the output directory.

```sh
tools/build-w65c22-i2c-examples.sh /tmp/via-pcf8574 pcf8574
```

From CrispWright, pass one of the emitted ROMs and its memory map to
the verifier. It repeats a cold boot, injects an address NACK, and holds
each bus line low in its own run. It checks the device output, bus timing,
and that the VIA releases both pins. Coverage is for the wired simulator.

```sh
node scripts/verify-crisplib-via-i2c-device.mjs eater pcf8574 /tmp/via-pcf8574/crispbasic.rom
node scripts/verify-crisplib-via-i2c-device.mjs gpascal pcf8574 /tmp/via-pcf8574/ack-basic.rom
```

For an edited CrispBASIC program, open the matching circuit and choose
**Export CrispLib firmware project…** with the corresponding W65C22 profile.
Build the extracted ZIP with `sh build.sh` and load
`build/crispbasic-result.json` into the same Code project.
[Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
