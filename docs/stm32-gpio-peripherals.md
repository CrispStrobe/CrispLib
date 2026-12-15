# Shift registers, seven-segment digit, TMP36, and keypad on STM32

For examples with one device per circuit, see the [STM32 and micro:bit device cards](stm32-microbit-gpio-device-cards.md).

In Brickwright, open **Circuit → Examples** and choose **CrispLib Shift
registers, display, and analog input** or **CrispLib 4×4 keypad**. Select
**STM32F030** or **STM32G030** and a language. Run the
firmware in **Sim mode** and open the serial console. A successful run
ends with `BUS OK`.

## Wiring and API

The two fixtures use PA0–PA7 on both boards. The keypad needs all eight
pins. In the other fixture both shift registers share PA2 with the
MCP3008 clock. Use logical pin numbers 0–7 in the API. USART1 is reserved
for the console, with TX on PA9 at 115200 baud.

| Part | Wiring | Named calls |
| --- | --- | --- |
| [74HC595](circuit-api/74hc595.md) | PA0 → SER, PA2 → SRCLK, PA1 → RCLK. /SRCLR high and /OE low. | Shift595Write |
| [74HC165](circuit-api/74hc165.md) | PA7 ← QH, PA2 → CLK, PA5 → /SH/LD. CLK INH and SER low. A, C, F and H high. | Shift165Read |
| [Seven-segment digit](circuit-api/seven-segment.md) | QA–QG drive A–G through individual 1 kΩ resistors. QH drives a separate bit-7 LED. | Segment595Digit, Segment595Clear |
| [TMP36](circuit-api/tmp36.md) and [MCP3008](circuit-api/mcp3008.md) | TMP36 OUT → CH0. PA2 → SCK, PA3 → DIN, PA6 → /CS, PA4 ← DOUT. Pull /CS up to 3.3 V through 10 kΩ. | AdcSelect, Tmp36Millivolts |
| [4×4 keypad](circuit-api/keypad-4x4.md) | In the separate keypad fixture, PA0–PA3 go to R0–R3 and PA4–PA7 to C0–C3. Columns use the GPIO input pull-ups. | Keypad4Scan |

Use a common ground and 3.3 V for the shift registers, sensor, and ADC.
The MCP3008 supply and VREF are both 3.3 V in the example. Pass 3300 as the
reference, or use the measured VREF in millivolts on a different board.
The /CS pull-up keeps the ADC idle while PA2 clocks the shift registers.
During an ADC transfer, PA1 stays low so the 595 holds its displayed
pattern. A subsequent 165 read captures its inputs again before shifting.

The shift example writes `0xA5` and reads the same byte from the 165.
It shows the glyph `A` for 100 ms and clears it. The TMP36 reads around
750 mV at 25 °C and 400 mV at −10 °C. Subtract 500 from the result to get
tenths of a degree Celsius. The keypad starts with R2/C1 held and reports
key code 10. A second scan reports 0 if you release the key in time.
A live temperature change or key release produces `LIVE OK` during replay.
[STM32F030 datasheet](https://www.st.com/resource/en/datasheet/stm32f030f4.pdf) ·
[STM32G030 datasheet](https://www.st.com/resource/en/datasheet/stm32g030f6.pdf) ·
[Peripheral datasheets](gpio-peripheral-batch.md#datasheets)

## Source programs

| Language | Shift registers, digit and TMP36 | Keypad |
| --- | --- | --- |
| ACK EM BASIC | [gpio-peripherals-ack.bas](../examples/circuit/stm32f030/gpio-peripherals-ack.bas) | [keypad-ack.bas](../examples/circuit/stm32f030/keypad-ack.bas) |
| CrispBASIC | [gpio-peripherals.bas](../examples/circuit/stm32f030/gpio-peripherals.bas) | [keypad.bas](../examples/circuit/stm32f030/keypad.bas) |
| CrispLogo | [gpio-peripherals.lgo](../examples/circuit/stm32f030/gpio-peripherals.lgo) | [keypad.lgo](../examples/circuit/stm32f030/keypad.lgo) |
| Cowgol | [gpio-peripherals.cow](../examples/circuit/stm32f030/gpio-peripherals.cow) | [keypad.cow](../examples/circuit/stm32f030/keypad.cow) |
| ACK Pascal | [gpio-peripherals.p](../examples/circuit/stm32f030/gpio-peripherals.p) | [keypad.p](../examples/circuit/stm32f030/keypad.p) |

## Build and replay

Use Arm GNU Toolchain with newlib-nano and the ACK Thumb platform. Set
`ACK`, `CRISPBASIC`, `LOGOC`, and `COWGOL_SOURCE` as shown in the
[STM32 native build instructions](stm32f030-spi-sensors.md#build-and-verify).
The raw binaries load at `0x08000000`. The STM32F030F4 has a 16 KiB
flash budget and the STM32G030C6 has 32 KiB. Each fixture builds only the
native services it needs. Physical board measurements are pending.

```sh
for board in stm32f030 stm32g030; do
  for fixture in gpio-peripherals keypad; do
    tools/build-stm32f030-circuit.sh "$fixture" "/tmp/$board-$fixture" "$board"
  done
done
```

For your own CrispBASIC source, choose **Export CrispLib firmware** in
the Code editor and select the recipe matching the board and circuit.
Build the archive and use **Load rebuilt CrispLib firmware** with the
same circuit. [Export and reimport guide](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)

Run the replay below in a Brickwright checkout with its pinned simulator
packages. The shift replay checks bit order, latch state, LED branch
current, timing, ADC input and reference voltage, and failures with the
MSB strap or MISO grounded. The keypad replay verifies one low driven row
at a time, high-impedance rows after scanning, key release, and rejection
of a second closed contact. Both fixtures replay live input twice and
check the unchanged gallery circuit. All 20 images reproduced byte for\nbyte, and all 90 instruction-level runs passed. Each of the four\nCrispBASIC recipes was built with an edited source, reimported, and\nreplayed on its matching circuit.

```sh
for board in stm32f030 stm32g030; do
  for fixture in gpio-peripherals keypad; do
    for lang in ack-basic crispbasic logo cowgol pascal; do
      node scripts/verify-crisplib-gpio-peripherals.mjs "$board" \
        "/tmp/$board-$fixture/$lang.bin" "$fixture"
    done
  done
done
```
