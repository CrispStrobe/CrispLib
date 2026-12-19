# Combined I²C workbenches on the 65C02

Open **Circuit → Examples** in CrispWright. Choose a lesson, select **6502
Breadboard** and your language, then start the simulator. The same shared
card also offers the other qualified boards.

| Lesson | What to look for |
| --- | --- |
| **CrispLib I²C peripherals** | A yellow LED lights on the PCF8574. The LCD shows `CRISP` and `OK` on separate rows. The DAC holds about 3.75 V. The program checks the RTC and verifies that the write-protected EEPROM keeps its original byte. |
| **CrispLib I²C sensor snapshots** | The program reads color, current, motion, light, and raw gas values. The serial check also tries an unused sensor address to confirm that failure clears the cached result. |
| **CrispLib SPI and I²C peripherals** | The MAX7219 shows a cross and the SSD1306 shows a pixel pattern. The program reads both ADC input modes and checks the light and magnetic angle sensors. See the [SPI and I²C wiring guide](w65c22-spi-sensors.md). |

All three use the W65C22's PB6 for SCL and PB7 for SDA (CrispLib pins 14
and 15). The peripheral bench uses a 5 V bus. The sensor bench uses two
bidirectional level shifters. TCS34725, INA219, MPU6050, and VEML7700
share the 3.3 V branch. The SGP30 has a 1.8 V branch. Both branches share
the controller's ground.

CrispBASIC, CrispLogo, and Cowgol use the Eater ROM map with the VIA at
`$6000` and serial output through the ACIA. ACK EM BASIC and ACK Pascal
use the ACK/G-Pascal preset with the VIA at `$7FF0` and serial output on
PA1. The schematic's address decoder makes the VIA available at both
addresses. CrispWright selects the appropriate preset for the source
language.

## Source and device APIs

| Lesson | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| I²C peripherals | [BASIC](../examples/circuit/via-i2c/peripherals-ack.bas) | [BASIC](../examples/circuit/via-i2c/peripherals.bas) | [Logo](../examples/circuit/via-i2c/peripherals.lgo) | [Cowgol](../examples/circuit/via-i2c/peripherals.cow) | [Pascal](../examples/circuit/via-i2c/peripherals.p) |
| Sensor snapshots | [BASIC](../examples/circuit/via-i2c/sensor-snapshots-ack.bas) | [BASIC](../examples/circuit/via-i2c/sensor-snapshots.bas) | [Logo](../examples/circuit/via-i2c/sensor-snapshots.lgo) | [Cowgol](../examples/circuit/via-i2c/sensor-snapshots.cow) | [Pascal](../examples/circuit/via-i2c/sensor-snapshots.p) |
| SPI and I²C | [BASIC](../examples/circuit/via-i2c/spi-sensors-ack.bas) | [BASIC](../examples/circuit/via-i2c/spi-sensors.bas) | [Logo](../examples/circuit/via-i2c/spi-sensors.lgo) | [Cowgol](../examples/circuit/via-i2c/spi-sensors.cow) | [Pascal](../examples/circuit/via-i2c/spi-sensors.p) |

The [device API index](circuit-api/README.md) links to each device's
functions, arguments, status values, and examples in all five languages.
The combined snapshot sources call those named functions directly.
The [standalone peripheral cards](w65c22-i2c-device-cards.md) and
[standalone SPI device cards](w65c22-spi-device-cards.md) demonstrate the
named calls for the devices in the other two benches.

## Build, edit, and replay

Set up the [65C02 toolchain](w65c22-i2c.md#build-and-replay), then build
the workbench you want. Each command produces five separate 32 KiB ROMs.

```sh
tools/build-w65c22-i2c-examples.sh /tmp/via-peripherals peripherals
tools/build-w65c22-i2c-examples.sh /tmp/via-snapshots sensor-snapshots
tools/build-w65c22-i2c-examples.sh /tmp/via-spi-sensors spi-sensors
```

To edit CrispBASIC, start with the source linked above. Open the matching
schematic and use **Export CrispLib firmware project…** with the matching
**65C02 with W65C22** recipe. Build the extracted ZIP and import
`build/crispbasic-result.json` into that Circuit project.
[Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)

From the CrispWright checkout, run these checks against the same wired
schematics. Use `gpascal` in place of `eater` for ACK EM BASIC and ACK
Pascal.

```sh
node scripts/verify-crisplib-via-i2c.mjs eater /tmp/via-peripherals/crispbasic.rom
node scripts/verify-crisplib-via-sensors.mjs eater /tmp/via-snapshots/crispbasic.rom
node scripts/verify-crisplib-spi-sensors-firmware.mjs /tmp/via-spi-sensors/crispbasic.rom eater --gallery
```
