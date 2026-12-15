# Shift registers, seven-segment digit, TMP36, and keypad on 65C02

For examples with one device per circuit, see the [retro GPIO device cards](retro-gpio-device-cards.md).

In **Circuit → Examples**, choose **CrispLib Shift registers, display, and
analog input** or **CrispLib 4×4 keypad**. Select **6502 Breadboard** and a language. Switch to **Sim mode** and open the serial
console. A successful gallery run ends with `BUS OK`.

These 32 KiB ROMs run on the 1 MHz W65C02 with a W65C22 VIA. The
circuit decodes the VIA over `$6000–$7FFF`, covering the Eater
registers at `$6000` and the G-Pascal registers at `$7FF0`. The two
fixtures share the same memory map. Use the pin numbers below when calling
the public APIs. The implementation is in the [W65C22 provider](../c/ports/w65c22/circuit.c).
[W65C22 datasheet](https://www.westerndesigncenter.com/documentation/w65c22.pdf)

## Shift registers, digit, and analog temperature

| Device | Wiring | Named calls |
| --- | --- | --- |
| [74HC595](circuit-api/74hc595.md) | PB1 → SER, PB0 → SRCLK, PB5 → RCLK. /SRCLR high and /OE low. | `Shift595Write(9, 8, 13, 165)` |
| [74HC165](circuit-api/74hc165.md) | QH → PB7, PB0 → CLK, PB6 → /SH/LD. CLK INH and SER low. A, C, F and H high. | `Shift165Read(15, 8, 14)` |
| [Seven-segment digit](circuit-api/seven-segment.md) | QA–QH → A–G and DP through individual 1 kΩ resistors. Common cathode to ground. | `Segment595Digit(9, 8, 13, 10)`, `Segment595Clear(9, 8, 13)` |
| [TMP36](circuit-api/tmp36.md) and [MCP3008](circuit-api/mcp3008.md) | Sensor OUT → CH0. PB0 → SCK, PB1 → DIN, PB3 → /CS, DOUT → PB4. /CS has a 10 kΩ pull-up to 5 V. | `AdcSelect(8, 9, 11, 12)`, `Tmp36Millivolts(0, 5000)` |

The program latches byte `0xA5`, reads the matching input pattern,
displays `A` and clears the digit. The ADC stays deselected while the
shift registers use the clock. The SPI transfer keeps the display's
storage clock low and preserves the 165's load line. Use 5 V and a
common ground for this fixture. Pass the actual MCP3008 VREF in
millivolts. The replay measures 747 mV at 25 °C and 400 mV at −10 °C.
Subtract 500 from the measured millivolts for tenths of a degree Celsius.
[Peripheral datasheets](gpio-peripheral-batch.md#datasheets)

## Matrix keypad

Connect PB4–PB7 to R0–R3 and PB0–PB3 to C0–C3. Each column has a
10 kΩ pull-up to 5 V. The driver drives one row low at a time and
releases it by changing the VIA pin to input. [Keypad4Scan](circuit-api/keypad-4x4.md)
takes `(12, 8)` on this fixture. It returns 10 with R2/C1 pressed,
0 with no key pressed, or −2 with multiple closed contacts. All rows
are inputs again when the call returns.

## Source and build

| Language | Shift registers, digit, and TMP36 | Keypad |
| --- | --- | --- |
| ACK EM BASIC | [gpio-peripherals-ack.bas](../examples/circuit/via-gpio-peripherals/gpio-peripherals-ack.bas) | [keypad-ack.bas](../examples/circuit/via-gpio-peripherals/keypad-ack.bas) |
| CrispBASIC | [gpio-peripherals.bas](../examples/circuit/via-gpio-peripherals/gpio-peripherals.bas) | [keypad.bas](../examples/circuit/via-gpio-peripherals/keypad.bas) |
| CrispLogo | [gpio-peripherals.lgo](../examples/circuit/via-gpio-peripherals/gpio-peripherals.lgo) | [keypad.lgo](../examples/circuit/via-gpio-peripherals/keypad.lgo) |
| Cowgol | [gpio-peripherals.cow](../examples/circuit/via-gpio-peripherals/gpio-peripherals.cow) | [keypad.cow](../examples/circuit/via-gpio-peripherals/keypad.cow) |
| ACK Pascal | [gpio-peripherals.p](../examples/circuit/via-gpio-peripherals/gpio-peripherals.p) | [keypad.p](../examples/circuit/via-gpio-peripherals/keypad.p) |

Use the [W65C22 toolchain setup](w65c22-gpio-motor.md#build-and-run-the-five-roms).
Set `ACK_EATER_DESCR` to the installed `share/ack/descr/eater65c02` file.
Run the build from the CrispLib checkout.

```sh
for fixture in gpio-peripherals keypad; do
  tools/build-w65c22-gpio-peripherals.sh "/tmp/via-$fixture" "$fixture"
done
```

Run the replay from Brickwright. Use `gpascal` for ACK EM BASIC
and ACK Pascal and `eater` for the other three languages.

```sh
for fixture in gpio-peripherals keypad; do
  for lang in ack-basic crispbasic logo cowgol pascal; do
    case "$lang" in ack-basic|pascal) profile=gpascal ;; *) profile=eater ;; esac
    node scripts/verify-crisplib-gpio-peripherals.mjs "$profile" "/tmp/via-$fixture/$lang.rom" "$fixture"
  done
done
```

To rebuild edited CrispBASIC from Brickwright, open the matching
Circuit fixture and paste in the CrispBASIC source. From Code's **…**
menu, choose **Export CrispLib firmware project…** and select the 65C02
recipe for that fixture. Extract the ZIP and run `sh build.sh` with
CrispBASIC, LLVM-MOS and Node.js. In the same project, choose **Load
rebuilt CrispLib firmware…** and select `build/crispbasic-result.json`
before starting Sim.
