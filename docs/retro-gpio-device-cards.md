# Individual GPIO peripherals on STC89, Z80, and 65C02

In a build from the [CrispWright qualification branch](https://github.com/CrispStrobe/crispwright/tree/feat/crisplib-pico2-dedicated-i2c), open **Circuit → Examples** and search for the part. Choose **STC89C52RC**, **Z80**, or **6502 Breadboard**, then select a language. Run the circuit and open the serial console. A successful check prints `BUS OK` or `BUS-OK`.

| Device API | STC89 Port 1 | Z80 latch and buffer | W65C22 Port B | What to look for |
| --- | --- | --- | --- | --- |
| [74HC595](circuit-api/74hc595.md) | P1.0, P1.2, P1.1 | latch Q1, Q0, Q4 | PB1, PB0, PB5 | Eight LEDs show 0xA5. An invalid byte leaves the outputs alone. |
| [74HC165](circuit-api/74hc165.md) | P1.7, P1.2, P1.5 | buffer D3, latch Q0, Q5 | PB7, PB0, PB6 | The strapped inputs read as 0xA5, most-significant bit first. Grounding H changes the byte. |
| [Seven-segment digit](circuit-api/seven-segment.md) | P1.0, P1.2, P1.1 | latch Q1, Q0, Q4 | PB1, PB0, PB5 | The common-cathode digit shows hexadecimal A, clears, then restores A. |
| [TMP36](circuit-api/tmp36.md) | P1.2, P1.3, P1.6, P1.4 | latch Q0, Q1, Q3, buffer D2 | PB0, PB1, PB3, PB4 | MCP3008 CH0 reads 0.75 V at 25 °C and 0.40 V at −10 °C with a 5 V reference. |

For the 74HC595 and digit, the table lists serial data, shift clock and latch
in that order. For the 74HC165 it lists serial input, shift clock and parallel
load. For TMP36 it lists the MCP3008 clock, MOSI, select and MISO. The sensor
feeds CH0. Both the converter and its reference use 5 V.

On STC89, the Port 1 bit is the API pin number. The Z80 latch is at port
`0x40` and the input buffer is at `0x41`. Use the pin numbers in the examples
to select the appropriate port and bit. On 65C02, PB0–PB7 are logical pins
8–15. CrispBASIC, CrispLogo and Cowgol run with the Eater memory map. ACK
EM BASIC and ACK Pascal use the G-Pascal map with the same circuit.
The [4×4 keypad](circuit-api/keypad-4x4.md) has its own existing card on
all three targets.

## Firmware sources

The device pages describe the named functions, arguments, and results in all five languages. The STC89 TMP36 card reuses the established standalone program.

### STC89

| Device | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| 74HC595 | [BASIC](../examples/circuit/stc89/74hc595-ack.bas) | [BASIC](../examples/circuit/stc89/74hc595.bas) | [Logo](../examples/circuit/stc89/74hc595.lgo) | [Cowgol](../examples/circuit/stc89/74hc595.cow) | [Pascal](../examples/circuit/stc89/74hc595.p) |
| 74HC165 | [BASIC](../examples/circuit/stc89/74hc165-ack.bas) | [BASIC](../examples/circuit/stc89/74hc165.bas) | [Logo](../examples/circuit/stc89/74hc165.lgo) | [Cowgol](../examples/circuit/stc89/74hc165.cow) | [Pascal](../examples/circuit/stc89/74hc165.p) |
| Seven-segment digit | [BASIC](../examples/circuit/stc89/seven-segment-ack.bas) | [BASIC](../examples/circuit/stc89/seven-segment.bas) | [Logo](../examples/circuit/stc89/seven-segment.lgo) | [Cowgol](../examples/circuit/stc89/seven-segment.cow) | [Pascal](../examples/circuit/stc89/seven-segment.p) |
| TMP36 | [BASIC](../examples/circuit/stc89/tmp36-ack.bas) | [BASIC](../examples/circuit/stc89/tmp36.bas) | [Logo](../examples/circuit/stc89/tmp36.lgo) | [Cowgol](../examples/circuit/stc89/tmp36.cow) | [Pascal](../examples/circuit/stc89/tmp36.p) |

### Z80/CP/M

| Device | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| 74HC595 | [BASIC](../examples/circuit/z80-spi/74hc595-ack.bas) | [BASIC](../examples/circuit/z80-spi/74hc595.bas) | [Logo](../examples/circuit/z80-spi/74hc595.lgo) | [Cowgol](../examples/circuit/z80-spi/74hc595.cow) | [Pascal](../examples/circuit/z80-spi/74hc595.p) |
| 74HC165 | [BASIC](../examples/circuit/z80-spi/74hc165-ack.bas) | [BASIC](../examples/circuit/z80-spi/74hc165.bas) | [Logo](../examples/circuit/z80-spi/74hc165.lgo) | [Cowgol](../examples/circuit/z80-spi/74hc165.cow) | [Pascal](../examples/circuit/z80-spi/74hc165.p) |
| Seven-segment digit | [BASIC](../examples/circuit/z80-spi/seven-segment-ack.bas) | [BASIC](../examples/circuit/z80-spi/seven-segment.bas) | [Logo](../examples/circuit/z80-spi/seven-segment.lgo) | [Cowgol](../examples/circuit/z80-spi/seven-segment.cow) | [Pascal](../examples/circuit/z80-spi/seven-segment.p) |
| TMP36 | [BASIC](../examples/circuit/z80-spi/tmp36-ack.bas) | [BASIC](../examples/circuit/z80-spi/tmp36.bas) | [Logo](../examples/circuit/z80-spi/tmp36.lgo) | [Cowgol](../examples/circuit/z80-spi/tmp36.cow) | [Pascal](../examples/circuit/z80-spi/tmp36.p) |

### W65C22

| Device | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| 74HC595 | [BASIC](../examples/circuit/via-gpio-peripherals/74hc595-ack.bas) | [BASIC](../examples/circuit/via-gpio-peripherals/74hc595.bas) | [Logo](../examples/circuit/via-gpio-peripherals/74hc595.lgo) | [Cowgol](../examples/circuit/via-gpio-peripherals/74hc595.cow) | [Pascal](../examples/circuit/via-gpio-peripherals/74hc595.p) |
| 74HC165 | [BASIC](../examples/circuit/via-gpio-peripherals/74hc165-ack.bas) | [BASIC](../examples/circuit/via-gpio-peripherals/74hc165.bas) | [Logo](../examples/circuit/via-gpio-peripherals/74hc165.lgo) | [Cowgol](../examples/circuit/via-gpio-peripherals/74hc165.cow) | [Pascal](../examples/circuit/via-gpio-peripherals/74hc165.p) |
| Seven-segment digit | [BASIC](../examples/circuit/via-gpio-peripherals/seven-segment-ack.bas) | [BASIC](../examples/circuit/via-gpio-peripherals/seven-segment.bas) | [Logo](../examples/circuit/via-gpio-peripherals/seven-segment.lgo) | [Cowgol](../examples/circuit/via-gpio-peripherals/seven-segment.cow) | [Pascal](../examples/circuit/via-gpio-peripherals/seven-segment.p) |
| TMP36 | [BASIC](../examples/circuit/via-gpio-peripherals/tmp36-ack.bas) | [BASIC](../examples/circuit/via-gpio-peripherals/tmp36.bas) | [Logo](../examples/circuit/via-gpio-peripherals/tmp36.lgo) | [Cowgol](../examples/circuit/via-gpio-peripherals/tmp36.cow) | [Pascal](../examples/circuit/via-gpio-peripherals/tmp36.p) |

## Build and replay

Set up the [STC89 toolchain](stc89-gpio-peripherals.md),
[CP/M toolchain](z80-gpio-peripherals.md), or
[W65C22 toolchains](w65c22-gpio-peripherals.md#source-and-build). Run the
builder from CrispLib with your board and device.

```sh
tools/build-stc89-circuit.sh /tmp/stc89-165 74hc165
tools/build-z80-circuit.sh 74hc165 /tmp/z80-165
tools/build-w65c22-gpio-peripherals.sh /tmp/via-165 74hc165
```

Run the verifier from CrispWright. It checks cold boots, LED or segment
currents, the 74HC165 input order, or the TMP36 conversion and injected
input faults, depending on the selected device.

```sh
node scripts/verify-crisplib-gpio-peripherals.mjs stc89 /tmp/stc89-165/crispbasic/74hc165.ihx 74hc165
node scripts/verify-crisplib-gpio-peripherals.mjs z80 /tmp/z80-165/crispbasic.com 74hc165
node scripts/verify-crisplib-gpio-peripherals.mjs eater /tmp/via-165/crispbasic.rom 74hc165
node scripts/verify-crisplib-gpio-peripherals.mjs gpascal /tmp/via-165/ack-basic.rom 74hc165
```

In Code, choose the board and device under **Export CrispLib firmware
project…** to build an edited CrispBASIC program and import it onto the
same circuit. [Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
