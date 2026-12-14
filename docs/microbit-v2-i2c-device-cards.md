# Individual I²C devices on micro:bit V2

In a build from the [Brickwright qualification branch](https://github.com/CrispStrobe/brickwright/tree/feat/crisplib-pico2-dedicated-i2c),
open **Circuit → Examples** and search for the part number. Choose
**micro:bit** and one of the five languages. The card loads the V2
breakout and its firmware. Start the simulator and open the serial console.
Success prints `I2C OK`, or `I2C-OK` in CrispLogo.

P0 is SCL and P1 is SDA on the breakout. Pass 0 and 1 to the named library
functions. A bidirectional level shifter connects the 3.3 V controller bus
to the 5 V device rail. The grounds join. The adapter uses TIMER1 for bit
timing and the micro:bit console UART for its result.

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
| PCF8574 | [BASIC](../examples/circuit/microbit-v2/pcf8574-ack.bas) | [BASIC](../examples/circuit/microbit-v2/pcf8574.bas) | [Logo](../examples/circuit/microbit-v2/pcf8574.lgo) | [Cowgol](../examples/circuit/microbit-v2/pcf8574.cow) | [Pascal](../examples/circuit/microbit-v2/pcf8574.p) |
| HD44780 16×2 | [BASIC](../examples/circuit/microbit-v2/hd44780-ack.bas) | [BASIC](../examples/circuit/microbit-v2/hd44780.bas) | [Logo](../examples/circuit/microbit-v2/hd44780.lgo) | [Cowgol](../examples/circuit/microbit-v2/hd44780.cow) | [Pascal](../examples/circuit/microbit-v2/hd44780.p) |
| DS3231 | [BASIC](../examples/circuit/microbit-v2/ds3231-ack.bas) | [BASIC](../examples/circuit/microbit-v2/ds3231.bas) | [Logo](../examples/circuit/microbit-v2/ds3231.lgo) | [Cowgol](../examples/circuit/microbit-v2/ds3231.cow) | [Pascal](../examples/circuit/microbit-v2/ds3231.p) |
| MCP4725 | [BASIC](../examples/circuit/microbit-v2/mcp4725-ack.bas) | [BASIC](../examples/circuit/microbit-v2/mcp4725.bas) | [Logo](../examples/circuit/microbit-v2/mcp4725.lgo) | [Cowgol](../examples/circuit/microbit-v2/mcp4725.cow) | [Pascal](../examples/circuit/microbit-v2/mcp4725.p) |
| AT24C02 | [BASIC](../examples/circuit/microbit-v2/at24c02-ack.bas) | [BASIC](../examples/circuit/microbit-v2/at24c02.bas) | [Logo](../examples/circuit/microbit-v2/at24c02.lgo) | [Cowgol](../examples/circuit/microbit-v2/at24c02.cow) | [Pascal](../examples/circuit/microbit-v2/at24c02.p) |

## Build and replay

Use the [micro:bit compiler and ACK setup](microbit-v2-i2c-peripherals.md#build-and-replay).
Run the build from CrispLib with the device name. Each language has its own
directory under the output directory.

```sh
tools/build-microbit-v2-circuit.sh /tmp/microbit-pcf8574 pcf8574
```

From Brickwright, pass one of the emitted language images to the verifier.
It compares two cold boots and holds each bus line low in turn. It also
makes the modeled device refuse its address while the bus stays wired,
then checks the returned address NACK. The replay checks both idle rail
voltages, open-drain pin release, standard-mode timing, and the behavior
in the table. Coverage is for the wired simulator.

```sh
node scripts/verify-crisplib-microbit-i2c-device.mjs pcf8574 /tmp/microbit-pcf8574/crispbasic/pcf8574.hex
```

For an edited CrispBASIC program, open the matching circuit and choose **Export
CrispLib firmware project…** with the corresponding micro:bit V2 device
profile. Build the extracted ZIP with `sh build.sh` and load
`build/crispbasic-result.json` into the same Code project.
[Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
