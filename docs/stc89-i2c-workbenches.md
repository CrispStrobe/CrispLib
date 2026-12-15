# Combined I²C and SPI workbenches on STC89

In a build from the [Brickwright qualification branch](https://github.com/CrispStrobe/brickwright/tree/feat/crisplib-pico2-dedicated-i2c),
open **Circuit → Examples**. Pick a workbench, choose **STC89C52RC** and
a language, then start the simulator. The board uses a 22.1184 MHz
oscillator in 12T mode and 8 KiB program flash.

| Workbench | What you see |
| --- | --- |
| **CrispLib I²C peripherals** | A yellow LED lights through the PCF8574. The LCD shows `HI` and `OK`. The DAC holds about 3.75 V. The program sets the RTC seconds and writes to a writable EEPROM and a write-protected one. |
| **CrispLib I²C sensor snapshots** | The program reads color, shunt current, acceleration, ambient light, and raw hydrogen data. The console reports `SENSOR OK` after the sample checks. |
| **CrispLib SPI and I²C peripherals** | The MAX7219 lights the four corner LEDs and the OLED draws a short column at its right edge. The program also checks an ADC code, the BH1750 light reading, and the AS5600 raw angle. |

P1.6 is I²C SCL and P1.7 is SDA. The STC89 side has 4.7 kΩ pull-ups to
5 V. The 5 V peripheral bench connects directly to those lines. The
sensor and mixed benches use a level shifter to the 3.3 V devices.
The SGP30 has a separate 1.8 V rail and level shifter. All rails share
ground.

The mixed bench uses P1.2 for SPI clock, P1.3 for controller data out,
and P1.4 for ADC data in. P1.5 selects the matrix and P1.0 selects
the ADC. Both SPI devices use 5 V. Each chip-select line has its own
pull-up. The two devices share clock and data out.

## Source and device APIs

| Workbench | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| I²C peripherals | [BASIC](../examples/circuit/stc89/i2c-peripherals-ack.bas) | [BASIC](../examples/circuit/stc89/i2c-peripherals.bas) | [Logo](../examples/circuit/stc89/i2c-peripherals.lgo) | [Cowgol](../examples/circuit/stc89/i2c-peripherals.cow) | [Pascal](../examples/circuit/stc89/i2c-peripherals.p) |
| Sensor snapshots | [BASIC](../examples/circuit/stc89/sensor-snapshots-ack.bas) | [BASIC](../examples/circuit/stc89/sensor-snapshots.bas) | [Logo](../examples/circuit/stc89/sensor-snapshots.lgo) | [Cowgol](../examples/circuit/stc89/sensor-snapshots.cow) | [Pascal](../examples/circuit/stc89/sensor-snapshots.p) |
| SPI and I²C | [BASIC](../examples/circuit/stc89/spi-sensors-ack.bas) | [BASIC](../examples/circuit/stc89/spi-sensors.bas) | [Logo](../examples/circuit/stc89/spi-sensors.lgo) | [Cowgol](../examples/circuit/stc89/spi-sensors.cow) | [Pascal](../examples/circuit/stc89/spi-sensors.p) |

Use the [device API index](circuit-api/README.md#device-reference) for
function signatures, arguments, status values, and an example in each
language. Each workbench build includes the calls used by that lesson.
Choose a [standalone device card](stc89-i2c-peripherals.md) for a broader
device-specific firmware profile. The Cowgol I²C peripheral example
sets the outputs and takes an RTC snapshot. The simulator verifies the
DAC voltage and EEPROM contents directly.

## Build, edit, and replay

Set up the [STC89 toolchains](stc89-circuit.md#build), then build the
workbench you want. The build targets the board’s 8 KiB flash limit.

```sh
tools/build-stc89-circuit.sh /tmp/stc89-i2c i2c-peripherals
tools/build-stc89-circuit.sh /tmp/stc89-snapshots sensor-snapshots
tools/build-stc89-circuit.sh /tmp/stc89-spi spi-sensors
```

With the matching schematic and CrispBASIC source open, select **Export
CrispLib firmware project…** and choose the matching STC89 recipe.
Build the extracted ZIP and import `build/crispbasic-result.json` into
the same project. [ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)

From the Brickwright checkout, run the wired replay on the rebuilt image.
Use `--compact` for the Cowgol I²C peripheral image.

```sh
node scripts/verify-crisplib-stc89-i2c.mjs i2c-peripherals /tmp/stc89-i2c/crispbasic/i2c-peripherals.ihx
node scripts/verify-crisplib-stc89-sensors.mjs sensor-snapshots /tmp/stc89-snapshots/crispbasic/sensor-snapshots.ihx
node scripts/verify-crisplib-stc89-spi-sensors.mjs spi-sensors /tmp/stc89-spi/crispbasic/spi-sensors.ihx
```

[Simulator qualification and image sizes](../reports/stc89-i2c-workbench-qualification.md)
