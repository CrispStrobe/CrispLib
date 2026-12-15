# BMP280 on 65C02 and Z80/CP/M

In Brickwright, open **Circuit → Examples → CrispLib BMP280**, then choose
**65C02** or **Z80** and a language. The reference circuit models a reading
of −12.5 °C and 98,760 Pa. The program checks both readings and prints
`SENSOR OK` after confirming that a read from the unused address reports an
error and clears both cached values.

| Board | SCL (14) | SDA (15) | Sensor supply |
| --- | --- | --- | --- |
| 65C02 with W65C22 | VIA PB6 | VIA PB7 | 3.3 V rail shared with the level shifter’s low side |
| Z80/CP/M | 74HCT244 input 1A1, with latch Q5 driving the open-drain sink | 74HCT244 input 1A0, with latch Q4 driving the open-drain sink | 3.3 V with pull-ups on the sensor bus |

Power the sensor and pull up the sensor bus from the 3.3 V rail. Use a
common ground. Tie CSB to 3.3 V for I²C. Tie SDO to 3.3 V for address
`0x77` (119), or to ground for `0x76` (118). The VIA bench uses a 5 V
processor-side bus. The Z80 board reads and drives the bus through the
buffer at port `0x41` and the latch at port `0x40`.

Call [Bmp280Begin](circuit-api/bmp280.md#bmp280beginscl-sda-address) once
with the two pin numbers and your address. Call
[Bmp280Sample](circuit-api/bmp280.md#bmp280samplescl-sda-address) for each
new reading. After it returns zero, use
[Bmp280TemperatureCode](circuit-api/bmp280.md#bmp280temperaturecode)
and [Bmp280Pressure](circuit-api/bmp280.md#bmp280pressure). Subtract 4000
from the temperature code to get hundredths of a degree Celsius. Multiply
the pressure code by 10 to get pascals. The reference reads codes 2750
and 9876. A failed sample invalidates both fields.

| ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- |
| [BASIC](../examples/circuit/retro-bmp280/bmp280-ack.bas) | [BASIC](../examples/circuit/retro-bmp280/bmp280.bas) | [Logo](../examples/circuit/retro-bmp280/bmp280.lgo) | [Cowgol](../examples/circuit/retro-bmp280/bmp280.cow) | [Pascal](../examples/circuit/retro-bmp280/bmp280.p) |

## Build and replay

Set up the [65C02 toolchain](w65c22-i2c.md#build-and-replay) or the
[Z80 toolchain](z80-spi-sensors.md#build-and-replay). The same example
sources build for both boards.

```sh
tools/build-w65c22-i2c-examples.sh /tmp/via-bmp280 bmp280
tools/build-z80-circuit.sh bmp280 /tmp/z80-bmp280
```

Open the matching circuit before exporting an edited CrispBASIC project.
Choose **Code → … → Export CrispLib firmware project…**, build the archive,
and load the resulting image back onto that circuit. To use `0x76`, move
the SDO connection to ground and update the addresses in the sample
before exporting. [Firmware ZIP and import workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)

Run the verifier from Brickwright with the pinned packages installed.
Use `gpascal` for the ACK ROMs and `eater` for the other three 65C02 images.

```sh
node scripts/verify-crisplib-display-sensor-servo.mjs gpascal bmp280 /tmp/via-bmp280/ack-basic.rom
node scripts/verify-crisplib-display-sensor-servo.mjs eater bmp280 /tmp/via-bmp280/crispbasic.rom
node scripts/verify-crisplib-display-sensor-servo.mjs z80 bmp280 /tmp/z80-bmp280/crispbasic.com
```

The simulator replays reading and conversion timing, an unexpected
chip ID, a missing sensor, and clock or data held low.
[Compiler pins, image hashes, and timings](../reports/retro-bmp280-qualification.md)
[Brickwright simulator evidence](https://github.com/CrispStrobe/brickwright/blob/feat/crisplib-pico2-dedicated-i2c/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#bmp280-on-65c02-and-z80cpm)
