# Individual I²C sensors on Z80 / CP/M

Open **Circuit → Examples** in a build from the [CrispWright qualification branch](https://github.com/CrispStrobe/crispwright/tree/feat/crisplib-pico2-dedicated-i2c).
Search for the part number, choose **Z80**, and select a language.
Start the simulator and open the serial console.
Success prints `SENSOR OK` or `SENSOR-OK` in CrispLogo.

The 7.3728 MHz Z80 latch board uses CrispLib pin 14 for SCL and 15 for
SDA. Outputs Q5 and Q4 of the latch at port `$40` drive the low-side
sinks. The buffer at port `$41` reads the lines. The first four sensors
share the 3.3 V bus with 4.7 kΩ pull-ups. The SGP30 has a separate 1.8 V
rail and a bidirectional I²C level shifter. The grounds join.
[Latch board wiring](z80-sensor-snapshots.md)

| Device API | Address | What the example checks |
| --- | --- | --- |
| [TCS34725](circuit-api/tcs34725.md) | `0x29` | Read the four color channels after integration. Check the chip ID and a not-ready reply. |
| [INA219](circuit-api/ina219.md) | `0x40` | Read the signed shunt code and the 4 mV-step bus-voltage register. |
| [MPU6050](circuit-api/mpu6050.md) | `0x68` | Read acceleration, temperature and gyro in one burst. Check the chip ID. |
| [VEML7700](circuit-api/veml7700.md) | `0x10` | Read ALS and white counts after integration. Check the clock period stays at or below 100 µs. |
| [SGP30](circuit-api/sgp30.md) | `0x58` | Read raw hydrogen and ethanol signals after the measurement delay. Check both CRC bytes with independent corruptions. |

## Source examples

Each device reference explains its named functions, arguments, return values,
and example calls for all five languages. The programs below use those same
functions, check the reading, and confirm that a failed sample clears the
previous result.

| Device | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| TCS34725 | [BASIC](../examples/circuit/z80-spi/tcs34725-ack.bas) | [BASIC](../examples/circuit/z80-spi/tcs34725.bas) | [Logo](../examples/circuit/z80-spi/tcs34725.lgo) | [Cowgol](../examples/circuit/z80-spi/tcs34725.cow) | [Pascal](../examples/circuit/z80-spi/tcs34725.p) |
| INA219 | [BASIC](../examples/circuit/z80-spi/ina219-ack.bas) | [BASIC](../examples/circuit/z80-spi/ina219.bas) | [Logo](../examples/circuit/z80-spi/ina219.lgo) | [Cowgol](../examples/circuit/z80-spi/ina219.cow) | [Pascal](../examples/circuit/z80-spi/ina219.p) |
| MPU6050 | [BASIC](../examples/circuit/z80-spi/mpu6050-ack.bas) | [BASIC](../examples/circuit/z80-spi/mpu6050.bas) | [Logo](../examples/circuit/z80-spi/mpu6050.lgo) | [Cowgol](../examples/circuit/z80-spi/mpu6050.cow) | [Pascal](../examples/circuit/z80-spi/mpu6050.p) |
| VEML7700 | [BASIC](../examples/circuit/z80-spi/veml7700-ack.bas) | [BASIC](../examples/circuit/z80-spi/veml7700.bas) | [Logo](../examples/circuit/z80-spi/veml7700.lgo) | [Cowgol](../examples/circuit/z80-spi/veml7700.cow) | [Pascal](../examples/circuit/z80-spi/veml7700.p) |
| SGP30 | [BASIC](../examples/circuit/z80-spi/sgp30-ack.bas) | [BASIC](../examples/circuit/z80-spi/sgp30.bas) | [Logo](../examples/circuit/z80-spi/sgp30.lgo) | [Cowgol](../examples/circuit/z80-spi/sgp30.cow) | [Pascal](../examples/circuit/z80-spi/sgp30.p) |

## Build and replay

Set up the [CP/M toolchain](z80-spi-sensors.md#build-and-replay), then
run the build from CrispLib with the device name. Each language produces
a separate COM image in the output directory.

```sh
tools/build-z80-circuit.sh tcs34725 /tmp/z80-tcs34725
```

From CrispWright, pass one of the emitted images to the verifier. It
compares two cold boots, injects an address NACK, and holds each line
low in a separate run. It checks bus voltages, register traffic, returned
bytes, and timing. It also checks the TCS34725, MPU6050, and SGP30 faults
in the table. Coverage is for the wired simulator.

```sh
node scripts/verify-crisplib-z80-i2c-sensors.mjs tcs34725 /tmp/z80-tcs34725/crispbasic.com
```

For an edited CrispBASIC program, open the matching circuit and choose
**Export CrispLib firmware project…** with the corresponding Z80/CP/M
profile. Build the extracted ZIP with `sh build.sh` and load
`build/crispbasic-result.json` into the same Code project.
[Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
