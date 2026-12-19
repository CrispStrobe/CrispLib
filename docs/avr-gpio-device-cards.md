# Individual GPIO peripherals on Uno R3 and classic Nano

Open **Circuit → Examples** in a build from the [CrispWright qualification branch](https://github.com/CrispStrobe/crispwright/tree/feat/crisplib-pico2-dedicated-i2c). Search for the part, choose **Uno** or **Nano**, and select a language. Run the circuit and open the serial console. A successful check prints `BUS OK` or `BUS-OK`. Both boards use the same 16 MHz ATmega328P firmware and separate circuit files.

| Device API | Arduino pins | What to look for |
| --- | --- | --- |
| [74HC595](circuit-api/74hc595.md) | D6 data, D7 clock, D8 latch | Eight LEDs show 0xA5. An out-of-range byte leaves the outputs alone. |
| [74HC165](circuit-api/74hc165.md) | A4 serial input, D7 clock, D10 parallel load | Read the strapped inputs as 0xA5, most-significant bit first. Grounding the H strap changes the result. |
| [Seven-segment digit](circuit-api/seven-segment.md) | D6 data, D7 clock, D8 latch | A common-cathode digit shows hexadecimal A for 100 ms, clears, then restores A so it remains visible. |
| [TMP36](circuit-api/tmp36.md) | D13 clock, D11 MOSI, D9 select, D12 MISO | The MCP3008 returns codes 153 at 25 °C and 82 at −10 °C. With the 5 V reference the library reports 747 mV and 400 mV. |
| [4×4 keypad](circuit-api/keypad-4x4.md) | D2–D5 rows, A0–A3 columns | The held 9 key returns code 10. Releasing it returns zero on the next scan. The library releases each row after reading it. |

Digital pins use their printed numbers. In API calls, A0–A4 are pins 14–18.
The 74HC595 outputs feed the LEDs or display through individual resistors.
The TMP36 output connects to MCP3008 channel 0. Power the converter and its
reference from the 5 V rail. The keypad uses the controller's column pull-ups.

## Firmware sources

The linked device references describe the public functions, arguments, and results in all five languages. The programs below use the same named APIs on both boards.

| Device | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| 74HC595 | [BASIC](../examples/circuit/atmega328p/74hc595-ack.bas) | [BASIC](../examples/circuit/atmega328p/74hc595.bas) | [Logo](../examples/circuit/atmega328p/74hc595.lgo) | [Cowgol](../examples/circuit/atmega328p/74hc595.cow) | [Pascal](../examples/circuit/atmega328p/74hc595.p) |
| 74HC165 | [BASIC](../examples/circuit/atmega328p/74hc165-ack.bas) | [BASIC](../examples/circuit/atmega328p/74hc165.bas) | [Logo](../examples/circuit/atmega328p/74hc165.lgo) | [Cowgol](../examples/circuit/atmega328p/74hc165.cow) | [Pascal](../examples/circuit/atmega328p/74hc165.p) |
| Seven-segment digit | [BASIC](../examples/circuit/atmega328p/seven-segment-ack.bas) | [BASIC](../examples/circuit/atmega328p/seven-segment.bas) | [Logo](../examples/circuit/atmega328p/seven-segment.lgo) | [Cowgol](../examples/circuit/atmega328p/seven-segment.cow) | [Pascal](../examples/circuit/atmega328p/seven-segment.p) |
| TMP36 | [BASIC](../examples/circuit/atmega328p/tmp36-ack.bas) | [BASIC](../examples/circuit/atmega328p/tmp36.bas) | [Logo](../examples/circuit/atmega328p/tmp36.lgo) | [Cowgol](../examples/circuit/atmega328p/tmp36.cow) | [Pascal](../examples/circuit/atmega328p/tmp36.p) |
| 4×4 keypad | [BASIC](../examples/circuit/atmega328p/keypad-ack.bas) | [BASIC](../examples/circuit/atmega328p/keypad.bas) | [Logo](../examples/circuit/atmega328p/keypad.lgo) | [Cowgol](../examples/circuit/atmega328p/keypad.cow) | [Pascal](../examples/circuit/atmega328p/keypad.p) |

## Build and replay

Set up the [AVR compilers](atmega328p-spi-sensors.md#build-and-replay). Run the
builders from CrispLib to emit one Intel HEX image per language.

```sh
tools/build-atmega328p-circuit.sh /tmp/avr-tmp36 tmp36
tools/build-atmega328p-ack-circuit.sh tmp36 /tmp/avr-tmp36
```

Run the verifier from CrispWright. It compares two cold boots and uses live
temperature or keypad changes and device-specific bad inputs where the circuit
has a readable peripheral.

```sh
node scripts/verify-crisplib-gpio-devices.mjs uno tmp36 /tmp/avr-tmp36/crispbasic.hex
node scripts/verify-crisplib-gpio-devices.mjs nano tmp36 /tmp/avr-tmp36/ack-pascal.hex
```

Select the matching board and device under **Export CrispLib firmware project…**
to rebuild an edited CrispBASIC example and import it back onto the circuit.
[Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
