# Native shift registers, seven-segment digit, TMP36, and keypad on micro:bit V2

For examples with one device per circuit, see the [STM32 and micro:bit device cards](stm32-microbit-gpio-device-cards.md).

In Brickwright, open **Circuit → Examples** and choose **CrispLib Shift registers,
display, and analog input** or **CrispLib 4×4 keypad**. Select **micro:bit**
and a language, then run in **Sim mode**.
Each card includes a wired breakout, schematic preview, and an nRF52833
Intel HEX image. Physical-board qualification is pending.

## Wiring and API

The pin numbers in the API are the labeled edge-connector numbers. Use a
common ground and 3.3 V. The two examples use separate circuits because
their pin assignments overlap.

| Part | Breakout wiring | Named calls |
| --- | --- | --- |
| [74HC595](circuit-api/74hc595.md) | P0 to SER, P13 to SRCLK, P1 to RCLK. /SRCLR high and /OE low. | Shift595Write |
| [74HC165](circuit-api/74hc165.md) | P2 reads QH, P13 drives CLK, P8 drives /SH/LD. CLK INH and SER low. A, C, F and H high. | Shift165Read |
| [Seven-segment digit](circuit-api/seven-segment.md) | QA–QG feed A–G through individual 1 kΩ resistors. QH drives a separate bit indicator. | Segment595Digit, Segment595Clear |
| [TMP36](circuit-api/tmp36.md) and [MCP3008](circuit-api/mcp3008.md) | Sensor OUT to CH0. P13 to SCK, P15 to DIN, P16 to /CS, P14 reads DOUT. Pull /CS up to 3.3 V through 10 kΩ. | AdcSelect, Tmp36Millivolts |
| [4×4 keypad](circuit-api/keypad-4x4.md) | R0–R3 to P0, P1, P2, P8. C0–C3 to P12, P13, P14, P16. The scanner sets input pull-ups on the columns. | Keypad4SetRows, Keypad4ScanColumns |

The /CS pull-up keeps the ADC idle when the shift registers use P13.
While the ADC clocks, the 595 storage clock stays low, so the LEDs keep
their state. The 165 loads its inputs again on each read. The fixture
displays the bits of \`0xA5\`, shows the glyph \`A\`, then clears the outputs.
Pass \`3300\` to \`Tmp36Millivolts\` for the supplied reference. The result is
about 750 mV at 25 °C and 400 mV at −10 °C. Subtract 500 from the result to
convert to tenths of a degree Celsius.
[micro:bit V2 edge connector](https://tech.microbit.org/hardware/edge-connector/) ·
[nRF52833 GPIO specification](https://docs.nordicsemi.com/r/bundle/ps_nrf52833/page/gpio.html?section=topic) ·
[Peripheral datasheets](gpio-peripheral-batch.md#datasheets)

## Read the keypad

Set the row mapping once, then scan using the four columns in physical
order. \`Keypad4SetRows\` returns 0 when it saves the map and −1 for a
duplicate or unsupported GPIO. A rejected map leaves the previous one in
effect. \`Keypad4ScanColumns\` returns 0 with no key and 1–16 by row and
column with one key held. It returns −1 for an unset or invalid mapping,
and −2 for multiple closed contacts. All rows are high impedance after
scanning. The supplied native firmware begins with the R2/C1 key held,
which returns 10.

<details>
<summary>ACK EM BASIC</summary>

\`\`\`basic
10 R0%=0:R1%=1:R2%=2:R3%=8
20 C0%=12:C1%=13:C2%=14:C3%=16
30 CALL clbkeypad4setrows(R0%,R1%,R2%,R3%,STATUS%)
40 IF STATUS%<>0 THEN 90
50 CALL clbkeypad4scancolumns(C0%,C1%,C2%,C3%,KEY%)
60 REM KEY% IS 10 WHEN R2/C1 IS HELD
90 END
\`\`\`

</details>

<details>
<summary>CrispBASIC</summary>

\`\`\`basic
status% = FNCircuitKeypad4SetRows(0, 1, 2, 8)
IF status% = 0 THEN PRINT FNCircuitKeypad4ScanColumns(12, 13, 14, 16)
\`\`\`

</details>

<details>
<summary>CrispLogo</summary>

\`\`\`logo
make "status (clkeypad4setrows 0 1 2 8)
if equalp :status 0 [print (clkeypad4scancolumns 12 13 14 16)]
\`\`\`

</details>

<details>
<summary>Cowgol</summary>

\`\`\`cowgol
var status := ClKeypad4SetRows(0, 1, 2, 8);
if status == 0 then
    var key := ClKeypad4ScanColumns(12, 13, 14, 16);
end if;
\`\`\`

</details>

<details>
<summary>ACK Pascal</summary>

\`\`\`pascal
status := ClKeypad4SetRows(0, 1, 2, 8);
if status = 0 then key := ClKeypad4ScanColumns(12, 13, 14, 16)
\`\`\`

</details>

## Source and build

| Language | Shift registers, digit and TMP36 | Keypad |
| --- | --- | --- |
| ACK EM BASIC | [gpio-peripherals-ack.bas](../examples/circuit/microbit-v2/gpio-peripherals-ack.bas) | [keypad-ack.bas](../examples/circuit/microbit-v2/keypad-ack.bas) |
| CrispBASIC | [gpio-peripherals.bas](../examples/circuit/microbit-v2/gpio-peripherals.bas) | [keypad.bas](../examples/circuit/microbit-v2/keypad.bas) |
| CrispLogo | [gpio-peripherals.lgo](../examples/circuit/microbit-v2/gpio-peripherals.lgo) | [keypad.lgo](../examples/circuit/microbit-v2/keypad.lgo) |
| Cowgol | [gpio-peripherals.cow](../examples/circuit/microbit-v2/gpio-peripherals.cow) | [keypad.cow](../examples/circuit/microbit-v2/keypad.cow) |
| ACK Pascal | [gpio-peripherals.p](../examples/circuit/microbit-v2/gpio-peripherals.p) | [keypad.p](../examples/circuit/microbit-v2/keypad.p) |

Use Arm GNU Toolchain with newlib-nano and set \`ACK\`, \`ACKDIR\`,
\`CRISPBASIC\`, \`LOGOC\`, and \`COWGOL_SOURCE\` to the [native micro:bit
toolchain](microbit-v2-spi-sensors.md). Run from the CrispLib checkout.

\`\`\`sh
tools/build-microbit-v2-circuit.sh /tmp/microbit-logic gpio-peripherals
tools/build-microbit-v2-circuit.sh /tmp/microbit-keypad keypad
\`\`\`

For your own CrispBASIC source, choose **Export CrispLib firmware** in
the Code editor. Pick the micro:bit V2 recipe matching the circuit, build
the archive, and use **Load rebuilt CrispLib firmware** from that project.
[Export and reimport guide](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)

## Simulator replay

Run from the Brickwright checkout with its installed Labwired package.
The keypad trace checks the row order, one low row at a time, the column
pull-ups, idle rows, key release, and rejection of a second closed contact.
The other replay checks the 165 bit order, the 595 latch and LED branch
currents, live temperature and reference voltages, and the responses to
an incorrect 165 strap and grounded ADC MISO.

\`\`\`sh
for lang in ack-basic crispbasic logo cowgol pascal; do
  node scripts/verify-crisplib-microbit-keypad.mjs "/tmp/microbit-keypad/$lang/keypad.hex"
  node scripts/verify-crisplib-gpio-peripherals.mjs microbit-v2 \
    "/tmp/microbit-logic/$lang/gpio-peripherals.hex"
done
\`\`\`
