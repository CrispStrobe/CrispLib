# Individual GPIO peripherals on STM32 and micro:bit V2

Open **Circuit → Examples** in a build from the [CrispWright qualification branch](https://github.com/CrispStrobe/crispwright/tree/feat/crisplib-pico2-dedicated-i2c). Search for the part, choose **STM32F030**, **STM32G030**, or **micro:bit V2**, then choose a language. Run the circuit and open the serial console. A successful check prints `BUS OK` or `BUS-OK`.

| Device API | STM32 GPIO | micro:bit edge pins | What to look for |
| --- | --- | --- | --- |
| [74HC595](circuit-api/74hc595.md) | PA0 data, PA2 clock, PA1 latch | P0 data, P13 clock, P1 latch | Eight LEDs show 0xA5. An invalid byte leaves the outputs alone. |
| [74HC165](circuit-api/74hc165.md) | PA7 serial input, PA2 clock, PA5 parallel load | P2 serial input, P13 clock, P8 parallel load | The strapped inputs read as 0xA5, most-significant bit first. Grounding H changes the byte. |
| [Seven-segment digit](circuit-api/seven-segment.md) | PA0 data, PA2 clock, PA1 latch | P0 data, P13 clock, P1 latch | The common-cathode digit shows hexadecimal A for 100 ms, clears, then restores A. |
| [TMP36](circuit-api/tmp36.md) | PA2 clock, PA3 MOSI, PA6 select, PA4 MISO | P13 clock, P15 MOSI, P16 select, P14 MISO | MCP3008 CH0 reads 0.75 V at 25 °C and 0.40 V at −10 °C with a 3.3 V reference. |

Use 3.3 V for peripheral power and the MCP3008 reference. The 74HC595 drives each LED or segment through its own resistor. On STM32, `PA7` is pin 7 in the API. On micro:bit, `P13` is pin 13. The [4×4 keypad](circuit-api/keypad-4x4.md) has its own existing card on all three boards.

## Firmware sources

Both STM32 boards use the same source and build separate firmware. Each device page describes the named functions, arguments, and results in all five languages.

### STM32F030 and STM32G030

| Device | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| 74HC595 | [BASIC](../examples/circuit/stm32f030/74hc595-ack.bas) | [BASIC](../examples/circuit/stm32f030/74hc595.bas) | [Logo](../examples/circuit/stm32f030/74hc595.lgo) | [Cowgol](../examples/circuit/stm32f030/74hc595.cow) | [Pascal](../examples/circuit/stm32f030/74hc595.p) |
| 74HC165 | [BASIC](../examples/circuit/stm32f030/74hc165-ack.bas) | [BASIC](../examples/circuit/stm32f030/74hc165.bas) | [Logo](../examples/circuit/stm32f030/74hc165.lgo) | [Cowgol](../examples/circuit/stm32f030/74hc165.cow) | [Pascal](../examples/circuit/stm32f030/74hc165.p) |
| Seven-segment digit | [BASIC](../examples/circuit/stm32f030/seven-segment-ack.bas) | [BASIC](../examples/circuit/stm32f030/seven-segment.bas) | [Logo](../examples/circuit/stm32f030/seven-segment.lgo) | [Cowgol](../examples/circuit/stm32f030/seven-segment.cow) | [Pascal](../examples/circuit/stm32f030/seven-segment.p) |
| TMP36 | [BASIC](../examples/circuit/stm32f030/tmp36-ack.bas) | [BASIC](../examples/circuit/stm32f030/tmp36.bas) | [Logo](../examples/circuit/stm32f030/tmp36.lgo) | [Cowgol](../examples/circuit/stm32f030/tmp36.cow) | [Pascal](../examples/circuit/stm32f030/tmp36.p) |

### micro:bit V2

| Device | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| 74HC595 | [BASIC](../examples/circuit/microbit-v2/74hc595-ack.bas) | [BASIC](../examples/circuit/microbit-v2/74hc595.bas) | [Logo](../examples/circuit/microbit-v2/74hc595.lgo) | [Cowgol](../examples/circuit/microbit-v2/74hc595.cow) | [Pascal](../examples/circuit/microbit-v2/74hc595.p) |
| 74HC165 | [BASIC](../examples/circuit/microbit-v2/74hc165-ack.bas) | [BASIC](../examples/circuit/microbit-v2/74hc165.bas) | [Logo](../examples/circuit/microbit-v2/74hc165.lgo) | [Cowgol](../examples/circuit/microbit-v2/74hc165.cow) | [Pascal](../examples/circuit/microbit-v2/74hc165.p) |
| Seven-segment digit | [BASIC](../examples/circuit/microbit-v2/seven-segment-ack.bas) | [BASIC](../examples/circuit/microbit-v2/seven-segment.bas) | [Logo](../examples/circuit/microbit-v2/seven-segment.lgo) | [Cowgol](../examples/circuit/microbit-v2/seven-segment.cow) | [Pascal](../examples/circuit/microbit-v2/seven-segment.p) |
| TMP36 | [BASIC](../examples/circuit/microbit-v2/tmp36-ack.bas) | [BASIC](../examples/circuit/microbit-v2/tmp36.bas) | [Logo](../examples/circuit/microbit-v2/tmp36.lgo) | [Cowgol](../examples/circuit/microbit-v2/tmp36.cow) | [Pascal](../examples/circuit/microbit-v2/tmp36.p) |

## Build and replay

Set up the [STM32 toolchain](stm32-gpio-peripherals.md#build-and-replay) or
the [micro:bit V2 toolchain](microbit-v2-circuit.md#build-and-replay). Run
the builder from CrispLib with your board and device.

```sh
tools/build-stm32f030-circuit.sh tmp36 /tmp/f030-tmp36 stm32f030
tools/build-stm32f030-circuit.sh tmp36 /tmp/g030-tmp36 stm32g030
tools/build-microbit-v2-circuit.sh /tmp/microbit-tmp36 tmp36
```

Run the verifier from CrispWright. It compares two cold boots and checks
visible output, the shifted input bits, or the TMP36 conversion and injected
input faults, depending on the selected part.

```sh
node scripts/verify-crisplib-gpio-devices.mjs stm32f030 tmp36 /tmp/f030-tmp36/crispbasic.bin
node scripts/verify-crisplib-gpio-devices.mjs stm32g030 tmp36 /tmp/g030-tmp36/crispbasic.bin
node scripts/verify-crisplib-gpio-devices.mjs microbit-v2 tmp36 /tmp/microbit-tmp36/crispbasic/tmp36.hex
```

In Code, select the board and device under **Export CrispLib firmware
project…** to build an edited CrispBASIC program and import it onto the same
circuit. [Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
