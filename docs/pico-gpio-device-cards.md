# Individual GPIO peripherals on Pico and Pico 2

Open **Circuit → Examples** in a build from the [CrispWright qualification branch](https://github.com/CrispStrobe/crispwright/tree/feat/crisplib-pico2-dedicated-i2c). Search for the part, choose **Pico** or **Pico 2**, and select a language. Run the circuit and open the serial console. A successful check prints `BUS OK` or `BUS-OK`.

| Device API | Pico GPIO | What to look for |
| --- | --- | --- |
| [74HC595](circuit-api/74hc595.md) | GP6 data, GP7 clock, GP8 latch | Eight LEDs show the byte 0xA5. An out-of-range byte leaves the outputs alone. |
| [74HC165](circuit-api/74hc165.md) | GP18 serial input, GP7 clock, GP10 parallel load | Read the strapped inputs as 0xA5, most-significant bit first. Moving the H strap to ground changes the result. |
| [Seven-segment digit](circuit-api/seven-segment.md) | GP6 data, GP7 clock, GP8 latch | A common-cathode digit shows hexadecimal A for 100 ms, clears, then restores A so it remains visible. |
| [TMP36](circuit-api/tmp36.md) | GP13 select, GP11 MOSI, GP9 clock, GP12 MISO | MCP3008 CH0 reads 0.75 V at 25 °C and 0.40 V at −10 °C. Both the ADC and its reference use 3.3 V. |
| [4×4 keypad](circuit-api/keypad-4x4.md) | GP2–GP5 rows, GP14–GP17 columns | The held 9 key returns code 10. Releasing it returns zero on the next scan. The library releases each row after reading it. |

## Firmware sources

The device references describe the public functions, arguments, and results in all five languages. The programs below use the same named APIs on both boards.

| Device | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| 74HC595 | [BASIC](../examples/circuit/pico-i2c/74hc595-ack.bas) | [BASIC](../examples/circuit/pico-i2c/74hc595.bas) | [Logo](../examples/circuit/pico-i2c/74hc595.lgo) | [Cowgol](../examples/circuit/pico-i2c/74hc595.cow) | [Pascal](../examples/circuit/pico-i2c/74hc595.p) |
| 74HC165 | [BASIC](../examples/circuit/pico-i2c/74hc165-ack.bas) | [BASIC](../examples/circuit/pico-i2c/74hc165.bas) | [Logo](../examples/circuit/pico-i2c/74hc165.lgo) | [Cowgol](../examples/circuit/pico-i2c/74hc165.cow) | [Pascal](../examples/circuit/pico-i2c/74hc165.p) |
| Seven-segment digit | [BASIC](../examples/circuit/pico-i2c/seven-segment-ack.bas) | [BASIC](../examples/circuit/pico-i2c/seven-segment.bas) | [Logo](../examples/circuit/pico-i2c/seven-segment.lgo) | [Cowgol](../examples/circuit/pico-i2c/seven-segment.cow) | [Pascal](../examples/circuit/pico-i2c/seven-segment.p) |
| TMP36 | [BASIC](../examples/circuit/pico-i2c/tmp36-ack.bas) | [BASIC](../examples/circuit/pico-i2c/tmp36.bas) | [Logo](../examples/circuit/pico-i2c/tmp36.lgo) | [Cowgol](../examples/circuit/pico-i2c/tmp36.cow) | [Pascal](../examples/circuit/pico-i2c/tmp36.p) |
| 4×4 keypad | [BASIC](../examples/circuit/pico-i2c/keypad-ack.bas) | [BASIC](../examples/circuit/pico-i2c/keypad.bas) | [Logo](../examples/circuit/pico-i2c/keypad.lgo) | [Cowgol](../examples/circuit/pico-i2c/keypad.cow) | [Pascal](../examples/circuit/pico-i2c/keypad.p) |

## Build and replay

Set up the [Pico SDK and compilers](pico-gpio-peripherals.md#build-and-replay).
Run the builder from CrispLib with the device and board you want.

```sh
tools/build-pico-circuit.sh seven-segment /tmp/pico-segment pico
tools/build-pico-circuit.sh seven-segment /tmp/pico2-segment pico2
```

From CrispWright, pass one of the emitted language images to the wired simulator
verifier. The verifier compares two independent power-on runs. It checks segment
current and display timing, shift order, live analog and keypad changes, or the
device-specific fault cases. See the table for expected behavior.

```sh
node scripts/verify-crisplib-pico-gpio-devices.mjs pico seven-segment /tmp/pico-segment/crispbasic.uf2
node scripts/verify-crisplib-pico-gpio-devices.mjs pico2 seven-segment /tmp/pico2-segment/crispbasic.elf
```

Select the matching board and device under **Export CrispLib firmware project…**
to rebuild an edited CrispBASIC example and import it back onto the circuit.
[Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
