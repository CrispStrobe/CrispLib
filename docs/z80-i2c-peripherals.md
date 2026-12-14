# 5 V I²C peripherals on Z80 / CP/M

The 7.3728 MHz Z80 latch board uses CrispLib pin 14 for SCL and pin 15
for SDA. Connect two 4.7 kΩ pull-ups to the 5 V rail and share ground.
A 74HC374 at port `$40` drives low-side NMOS sinks for SCL on Q5 and SDA
on Q4. The port `$41` buffer reads SCL on bit 1 and SDA on bit 0. The
circuit uses the [same latch and address decoder as the 3.3 V sensor board](z80-sensor-snapshots.md).

| Device API | Address | What the example checks |
| --- | --- | --- |
| [PCF8574 GPIO expander](circuit-api/pcf8574.md) | `0x20` | Writing `0xfb` lights the LED on P2. Reading back gives `0xfb`. |
| [HD44780 16×2 LCD](circuit-api/hd44780.md) | `0x27` | A PCF8574 backpack shows `CRISP` on row 0 and `OK` at column 2 on row 1. |
| [DS3231 clock](circuit-api/ds3231.md) | `0x68` | Set seconds to 12, read the clock, and check a temperature of −10.25 °C. |
| [MCP4725 DAC](circuit-api/mcp4725.md) | `0x61` | Code 3072 produces approximately 3.75 V. |
| [AT24C02 EEPROM](circuit-api/at24c02.md) | `0x50` and `0x51` | Write 195 at byte 255. A second, write-protected device keeps 255. |

Use the named LCD begin, clear, cursor and text operations to write a
message. ACK EM BASIC passes a string variable to `clblcd16text`.
CrispBASIC and Cowgol pass a string to their named text operation.
ACK Pascal passes a packed character array and its length. In the compact
CrispLogo example, `cllcdcapture` and `cllcdrestore` send a `PRINT` of a
word to the display. The [HD44780 API page](circuit-api/hd44780.md) documents
arguments, return values, and examples.

The [standalone Z80 device cards](z80-i2c-device-cards.md) each use a
separate circuit and show the named library calls in all five languages.

## Build the five CP/M programs

Use the [Z80 tool setup](z80-sensor-snapshots.md#build-the-five-cpm-programs).
The build adapts the portable source to the Z80 pin map and console, then
writes the CP/M source variants under `peripheral-source/`.

```sh
tools/build-z80-circuit.sh i2c-peripherals /tmp/crisplib-z80-i2c
```

- [ACK EM BASIC](../examples/circuit/atmega328p/i2c-peripherals-ack.bas)
- [CrispBASIC](../examples/circuit/atmega328p/i2c-peripherals.bas)
- [CrispLogo](../examples/circuit/atmega328p/i2c-peripherals.lgo)
- [Cowgol](../examples/circuit/atmega328p/i2c-peripherals.cow)
- [ACK Pascal](../examples/circuit/atmega328p/i2c-peripherals.p)
- [Z80 source preparation](../tools/prepare-z80-i2c-sources.sh)
- [Z80 C provider](../c/ports/z80-latch/i2c-peripheral-circuit.c)

## Run and verify

In a Brickwright build with these examples, open **Circuit → Examples**,
search for **CrispLib I²C peripherals**, then choose **Z80** and a language.
Switch to **Sim mode** and open the Controller’s serial console. It
prints `I2C OK` after the checks pass.

From the Brickwright checkout, run the electrical replay.

```sh
for language in ack-basic crispbasic logo cowgol pascal; do
  node scripts/verify-crisplib-stm32-i2c-peripherals.mjs \
    "/tmp/crisplib-z80-i2c/$language.com" z80
done
```

All ten cold boots produced 119 bus transfers and four repeated STARTs.
The DAC output measured 3.746 V. Each program rejected an unused address,
observed the EEPROM write-cycle delay, and distinguished the writable
part from the protected part. Four additional cases per language held
SCL or SDA low, then confirmed that the firmware could retry if the line
was released. The driver turned both low-side sinks off on a timeout.
These are Brickwright simulator results.

The ACK Pascal build links a small literal-copy routine for the packed
array passed to the LCD. It produces a 16,078-byte program that fits the
CP/M transient program area.

Chromium opened and ran all five native programs from their Circuit cards.
The schematic loaded, the LCD text appeared in the circuit state, and
the serial console reported `I2C OK`. [Brickwright gallery source](https://github.com/CrispStrobe/brickwright/commit/1cbc6ec3a2e77d74a342ea2af184b16de9a935bd) ·
[Combined hosted build](https://github.com/CrispStrobe/brickwright/actions/runs/49027466263)
