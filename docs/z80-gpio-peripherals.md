# Native shift registers, seven-segment digit, TMP36, and keypad on Z80/CP/M

For examples with one device per circuit, see the [retro GPIO device cards](retro-gpio-device-cards.md).

In CrispWright, open **Circuit → Examples** and choose **CrispLib Shift registers,
display, and analog input** or **CrispLib 4×4 keypad**. Select **Z80** and a
language to load a native CP/M COM program. The wired fixture
contains a 7.3728 MHz Z80, 64 KiB of RAM, an output latch at port `0x40`,
and an input buffer at port `0x41`. Successful runs print `BUS OK`.

## Shift registers and temperature sensor

| Device | Wiring | Named call |
| --- | --- | --- |
| [74HC595](circuit-api/74hc595.md) | Latch Q1 → SER, Q0 → SRCLK, Q4 → RCLK. /SRCLR high and /OE low. | `Shift595Write(9, 8, 16, 165)` |
| [74HC165](circuit-api/74hc165.md) | Buffer D3 ← QH, latch Q0 → CLK, Q5 → /SH/LD. CLK INH and SER low. A, C, F and H high. | `Shift165Read(13, 8, 17)` |
| [Seven-segment digit](circuit-api/seven-segment.md) | QA–QG feed A–G through one 1 kΩ resistor each. QH drives a separate bit indicator. | `Segment595Digit(9, 8, 16, 10)`, `Segment595Clear(9, 8, 16)` |
| [TMP36](circuit-api/tmp36.md) and [MCP3008](circuit-api/mcp3008.md) | Sensor OUT → CH0. Q0 → SCK, Q1 → DIN, Q3 → /CS, buffer D2 ← DOUT. /CS has a 10 kΩ pull-up. | `AdcSelect(8, 9, 11, 12)`, `Tmp36Millivolts(0, 5000)` |

Use 5 V and a common ground with the shift registers, ADC, and sensor.
The program first lights the LEDs for byte `0xA5`, reads the matching input
pattern, shows `A`, and clears the digit. It holds each LED pattern through
a 100 ms delay. The ADC stays deselected while the shift registers use the
clock. The SPI transfer keeps Q4 low so the 595 storage register keeps its
state. Use the actual MCP3008 VREF in millivolts. At 5 V, the model converts
25 °C to 747 mV and −10 °C to 400 mV. Subtract 500 for tenths of a degree
Celsius. [Peripheral datasheets](gpio-peripheral-batch.md#datasheets)

## Matrix keypad

In the separate keypad fixture, latch Q4–Q7 control the gates of four
low-side N-channel switches. Their drains connect to R0–R3 and their
sources to ground. A high latch bit drives that row low via its switch.
A low latch bit releases it. C0–C3 have individual 10 kΩ pull-ups to 5 V
and feed the first four inputs on the 74HCT244. The buffer only drives the
CPU data bus for reads of port `0x41`.

Call [Keypad4Scan](circuit-api/keypad-4x4.md) with `(16, 12)` for that mapping.
It returns 10 with R2/C1 held and 0 after release. Multiple closed
positions return −2. The scan switches off all row sinks before it
returns.
[74HCT244 data sheet](https://www.ti.com/product/SN74HCT244) ·
[2N7000 data sheet](https://www.onsemi.com/pdf/datasheet/nds7002a-d.pdf)

## Edit and rebuild from CrispWright

Open the matching Circuit example, then paste the CrispBASIC source from
the source table into the Code Editor. In Code's **…** menu, choose
**Export CrispLib firmware project…** and select the recipe for your
fixture, such as **Z80/CP/M · 4×4 keypad**. The ZIP contains your exact source,
the build inputs and the reference wiring.

Extract it and run `sh build.sh` with CrispBASIC, Node.js, and CP/M-capable ACK, with `ACK` and `ACKDIR` set.
In the same CrispWright project, choose **Load rebuilt CrispLib
firmware…**, select `build/crispbasic-result.json`, and start Sim. The
import checks that the current draft and circuit match the ones exported.

## Source and build

| Language | Shift registers, digit and TMP36 | Keypad |
| --- | --- | --- |
| ACK EM BASIC | [gpio-peripherals-ack.bas](../examples/circuit/z80-spi/gpio-peripherals-ack.bas) | [keypad-ack.bas](../examples/circuit/z80-spi/keypad-ack.bas) |
| CrispBASIC | [gpio-peripherals.bas](../examples/circuit/z80-spi/gpio-peripherals.bas) | [keypad.bas](../examples/circuit/z80-spi/keypad.bas) |
| CrispLogo | [gpio-peripherals.lgo](../examples/circuit/z80-spi/gpio-peripherals.lgo) | [keypad.lgo](../examples/circuit/z80-spi/keypad.lgo) |
| Cowgol | [gpio-peripherals.cow](../examples/circuit/z80-spi/gpio-peripherals.cow) | [keypad.cow](../examples/circuit/z80-spi/keypad.cow) |
| ACK Pascal | [gpio-peripherals.p](../examples/circuit/z80-spi/gpio-peripherals.p) | [keypad.p](../examples/circuit/z80-spi/keypad.p) |

Set the compilers up as in the [Z80 SPI guide](z80-spi-sensors.md#build-and-replay).
Run the build from the CrispLib checkout and the replay from CrispWright.

```sh
for fixture in gpio-peripherals keypad; do
  tools/build-z80-circuit.sh "$fixture" "/tmp/z80-$fixture"
done
```

```sh
for fixture in gpio-peripherals keypad; do
  for lang in ack-basic crispbasic logo cowgol pascal; do
    node scripts/verify-crisplib-gpio-peripherals.mjs z80 "/tmp/z80-$fixture/$lang.com" "$fixture"
  done
done
```

The simulator extracts the latch, input-buffer ports, and RAM ranges from the
authored circuits. The replay covers LED currents, 165 bit order, ADC
reference and temperature changes, grounded MISO, keypad release, and
rejection of a second closed contact.
