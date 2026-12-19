# Native shift registers, seven-segment digit, TMP36, and keypad on STC89

For examples with one device per circuit, see the [retro GPIO device cards](retro-gpio-device-cards.md).

In CrispWright, open **Circuit → Examples**. Choose **Shift registers and
seven-segment digit**, **TMP36 temperature**, or **4×4 keypad**, then select
**STC89C52RC** and a language. The three fixtures keep
each STC89C52RC firmware image within its 8 KiB flash budget. Run in **Sim mode**
and open the serial console. A successful gallery run ends with `BUS OK`.

## Pins and named calls

The API pin number is the bit number on Port 1. The fixtures use a common
ground and 5 V. UART1 uses P3.0 and P3.1. The authored CPU clock is 22.1184 MHz
in 12T mode.

| Device | Port 1 wiring | Named calls |
| --- | --- | --- |
| [74HC595](circuit-api/74hc595.md) | P1.0 → SER, P1.2 → SRCLK, P1.1 → RCLK. /SRCLR high and /OE low. | Shift595Write |
| [74HC165](circuit-api/74hc165.md) | P1.7 ← QH, P1.2 → CLK, P1.5 → /SH/LD. CLK INH and SER low. A, C, F and H high. | Shift165Read |
| [Seven-segment digit](circuit-api/seven-segment.md) | QA–QG feed A–G through individual 1 kΩ resistors; QH feeds the bit-7 LED. | Segment595Digit, Segment595Clear |
| [TMP36](circuit-api/tmp36.md) and [MCP3008](circuit-api/mcp3008.md) | TMP36 OUT → CH0. P1.2 → SCK, P1.3 → DIN, P1.6 → /CS, P1.4 ← DOUT. /CS has a 10 kΩ pull-up. | AdcSelect, Tmp36Millivolts |
| [4×4 keypad](circuit-api/keypad-4x4.md) | P1.0–P1.3 → R0–R3. P1.4–P1.7 → C0–C3. | Keypad4Scan |

The keypad call is `Keypad4Scan(0, 4)`. It drives the selected row low and
writes a one to release it. The STC89's quasi-bidirectional mode then
holds the row weakly high. The same weak pull-ups hold the columns
high until a key connects a column to the selected low row. The authored
key is R2/C1, which returns 10.
[STC89C52RC datasheet, Port 1 and GPIO modes](https://www.stcmicro.com/datasheet/STC89C51RC-en.pdf)

The temperature example calls `AdcSelect(2, 3, 6, 4)` and
`Tmp36Millivolts(0, 5000)`. Pass the actual VREF in millivolts if it differs
from 5 V. The 25 °C circuit measures 747 mV after ADC quantization, and
a drop to −10 °C measures 400 mV in replay. Subtract 500 from the measured
millivolts to obtain tenths of a degree Celsius.
[TMP36 and MCP3008 datasheets](gpio-peripheral-batch.md#datasheets)

## Source programs

| Language | Shift registers and digit | TMP36 | Keypad |
| --- | --- | --- | --- |
| ACK EM BASIC | [shift-registers-ack.bas](../examples/circuit/stc89/shift-registers-ack.bas) | [tmp36-ack.bas](../examples/circuit/stc89/tmp36-ack.bas) | [keypad-ack.bas](../examples/circuit/stc89/keypad-ack.bas) |
| CrispBASIC | [shift-registers.bas](../examples/circuit/stc89/shift-registers.bas) | [tmp36.bas](../examples/circuit/stc89/tmp36.bas) | [keypad.bas](../examples/circuit/stc89/keypad.bas) |
| CrispLogo | [shift-registers.lgo](../examples/circuit/stc89/shift-registers.lgo) | [tmp36.lgo](../examples/circuit/stc89/tmp36.lgo) | [keypad.lgo](../examples/circuit/stc89/keypad.lgo) |
| Cowgol | [shift-registers.cow](../examples/circuit/stc89/shift-registers.cow) | [tmp36.cow](../examples/circuit/stc89/tmp36.cow) | [keypad.cow](../examples/circuit/stc89/keypad.cow) |
| ACK Pascal | [shift-registers.p](../examples/circuit/stc89/shift-registers.p) | [tmp36.p](../examples/circuit/stc89/tmp36.p) | [keypad.p](../examples/circuit/stc89/keypad.p) |

## Edit and rebuild from CrispWright

Open the matching Circuit example, then paste the CrispBASIC source from
the source table into the Code Editor. In Code's **…** menu, choose
**Export CrispLib firmware project…** and select the recipe for your
fixture, such as **STC89 · 4×4 keypad**. The ZIP contains your exact source,
the build inputs and the reference wiring.

Extract it and run `sh build.sh` with CrispBASIC, Node.js, and SDCC and Python 3.
In the same CrispWright project, choose **Load rebuilt CrispLib
firmware…**, select `build/crispbasic-result.json`, and start Sim. The
import checks that the current draft and circuit match the ones exported.

## Build and replay

Set `ACKDIR`, `CRISPBASIC`, `LOGOC`, and `COWGOL_SOURCE` as in the
[STC89 build guide](stc89-circuit.md#build). CrispBASIC, CrispLogo and Cowgol use SDCC after compiling to C.

```sh
for fixture in shift-registers tmp36 keypad; do
  tools/build-stc89-circuit.sh "/tmp/stc89-$fixture" "$fixture"
done
```

Run the following from the CrispWright checkout with its installed
8051 simulator. The replay measures the LED currents, the 165 bit order,
the ADC reference and live temperature, and the keypad row release.
It also tests an incorrect 165 strap, grounded ADC MISO, and two closed
keypad contacts. These are simulator measurements.

```sh
for fixture in shift-registers tmp36 keypad; do
  for lang in ack-basic crispbasic logo cowgol pascal; do
    out="/tmp/stc89-$fixture"
    if [ "$lang" = pascal ]; then
      image="$out/$fixture.ihx"
    else
      image="$out/$lang/$fixture.ihx"
    fi
    node scripts/verify-crisplib-gpio-peripherals.mjs stc89 "$image" "$fixture"
  done
done
```

## Combined digital and analog workbench

In CrispWright, open **Circuit → Examples → Shift registers, display, and
analog input**, then choose **STC89C52RC** and a language. The program writes
the pattern `0xA5` to the [74HC595](circuit-api/74hc595.md), reads the same
pattern from the [74HC165](circuit-api/74hc165.md), displays **A** on the
[seven-segment display](circuit-api/seven-segment.md), and clears it. It then
reads the [TMP36](circuit-api/tmp36.md) twice through the
[MCP3008](circuit-api/mcp3008.md).

| Pin | Connection |
| --- | --- |
| P1.0, P1.1 | 74HC595 serial data and latch clock |
| P1.2 | Shared clock for the 74HC595, 74HC165 and MCP3008 |
| P1.3, P1.4 | MCP3008 DIN and DOUT |
| P1.5, P1.7 | 74HC165 parallel load and serial output |
| P1.6 | MCP3008 chip select with pull-up |

The pull-up keeps the ADC deselected during shift operations. During ADC
transfers the output latch stays fixed, so the shared clock cannot change
the visible display. This fixture uses all eight Port 1 pins. Open the
standalone keypad lesson to try the matrix keypad.

| Language | Complete program |
| --- | --- |
| ACK EM BASIC | [gpio-peripherals-ack.bas](../examples/circuit/stc89/gpio-peripherals-ack.bas) |
| CrispBASIC | [gpio-peripherals.bas](../examples/circuit/stc89/gpio-peripherals.bas) |
| CrispLogo | [gpio-peripherals.lgo](../examples/circuit/stc89/gpio-peripherals.lgo) |
| Cowgol | [gpio-peripherals.cow](../examples/circuit/stc89/gpio-peripherals.cow) |
| ACK Pascal | [gpio-peripherals.p](../examples/circuit/stc89/gpio-peripherals.p) |

Use `gpio-peripherals` as the fixture name in the build and replay commands
above. The normal Circuit run shows `BUS OK` on the serial console. The
wired replay also changes the TMP36 from 25 °C to −10 °C between samples
and expects `LIVE OK`. See the [simulator qualification report](../reports/stc89-combined-gpio-qualification.md).
