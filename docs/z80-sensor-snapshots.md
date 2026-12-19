# I²C sensors on Z80 / CP/M

The Z80 latch board uses CrispLib pin 14 for SCL and pin 15 for SDA. Connect
the five sensors to the 3.3 V rail and share ground with the Z80 board.
Fit a 4.7 kΩ pull-up to 3.3 V on each bus line. A 74HC374 at port `$40`
drives two NMOS low-side sinks. Q5 pulls SCL low and Q4 pulls SDA low. The
read buffer at port `$41` samples SDA on bit 0 and SCL on bit 1. The
CrispLib transport is timed for the simulator’s 7.3728 MHz Z80.
[Existing latch-board wiring](z80-spi-sensors.md#port-and-power-wiring)

| Device API | Address | What the example reads |
| --- | --- | --- |
| [TCS34725 color sensor](circuit-api/tcs34725.md) | `0x29` | 50,000 clear counts in the RGBC burst |
| [INA219 shunt and bus monitor](circuit-api/ina219.md) | `0x40` | Signed shunt code −1250 and bus voltage register `0x2582` |
| [MPU6050 motion sensor](circuit-api/mpu6050.md) | `0x68` | Y acceleration −0.5 g and X gyro −20 °/s |
| [VEML7700 ambient light sensor](circuit-api/veml7700.md) | `0x10` | 40,000 ambient counts and 25,600 white counts |
| [SGP30 raw gas signals](circuit-api/sgp30.md) | `0x58` | Raw hydrogen code 38 and ethanol code 26 after both CRC checks |

Call the device’s named `Begin` once if it has one. Then call `Sample`,
check the returned status, and use the named result getters before sampling
another device. The device pages cover arguments, return values, and
examples in all five languages. The compact CP/M CrispLogo program checks
one representative result byte per sensor. The electrical replay checks
the full wire responses for every program.

The [standalone Z80 sensor cards](z80-i2c-sensor-cards.md) each use a
separate circuit and show the named library calls in all five languages.

## Build the five CP/M programs

Set `ACK`, `CRISPBASIC`, `LOGOC`, and `COWGOL_SOURCE` as described in the
[latch board tool setup](z80-spi-sensors.md#build-and-replay). From the
Cowgol checkout, build its native EM22 tools if they are missing.

```sh
python3 scripts/build-native.py -j2 bin/cowfe-for-em22-with-ncgen \
  bin/cowbe-for-em22-with-ncgen bin/cowlink-for-em22-with-ncgen \
  bin/cowwrap-with-ncgen
```

From CrispLib, build the programs with the [latch provider](../c/ports/z80-latch/i2c-snapshot-circuit.c) and
[8080-compatible I²C timing code](../c/ports/z80-latch/i2c-i80.s).

```sh
tools/build-z80-circuit.sh sensor-snapshots /tmp/crisplib-z80-sensors
```

The build copies the portable programs into `snapshot-source/` with the
Z80 pin numbers and CP/M console bindings. CrispLogo has its own compact
source for the CP/M memory budget.

- [ACK EM BASIC](../examples/circuit/atmega328p/sensor-snapshots-ack.bas)
- [CrispBASIC](../examples/circuit/atmega328p/sensor-snapshots.bas)
- [CrispLogo](../examples/circuit/z80-spi/sensor-snapshots.lgo)
- [Cowgol](../examples/circuit/atmega328p/sensor-snapshots.cow)
- [ACK Pascal](../examples/circuit/atmega328p/sensor-snapshots.p)

## Simulator qualification

The wired replay passed two cold boots and four sensor faults per
language. It checks full I²C responses, repeated starts, NACK and sample
cache clearing, integration waits, and the 3.3 V idle bus. It also checks
the TCS34725 device ID and ready flag and corrupts each SGP30 checksum
independently. The VEML7700 clock periods measured 27.3–46.4 µs. The
SGP30 command-to-read interval was 25.631 ms. Testing covered the CrispWright
simulator. Physical Z80 boards remain unqualified.

From a CrispWright checkout containing this example, run the replay
against the native binaries.

```sh
for language in ack-basic crispbasic logo cowgol pascal; do
  node scripts/verify-crisplib-sensor-snapshots.mjs z80 \
    "/tmp/crisplib-z80-sensors/$language.com"
done
```

In a build with the gallery cards, open **Circuit → Examples** and search
for **CrispLib I²C sensor snapshots**. Choose **Z80** and a language, switch to
**Sim mode**, and open the Controller’s serial console for `SENSOR OK`.
Chromium verified the schematic and the serial result for all five cards
from a local CrispWright build. [Gallery source on CrispWright main](https://github.com/CrispStrobe/crispwright/commit/beb1cf35)
[Combined hosted build](https://github.com/CrispStrobe/crispwright/actions/runs/49027466263)
