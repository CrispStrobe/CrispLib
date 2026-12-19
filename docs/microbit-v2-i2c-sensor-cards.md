# Individual I²C sensors on micro:bit V2

Open **Circuit → Examples** in a build from the [CrispWright qualification branch](https://github.com/CrispStrobe/crispwright/tree/feat/crisplib-pico2-dedicated-i2c).
Search for the part number, choose **micro:bit V2**, and select a language.
Start the simulator and open the serial console.
Success prints `SENSOR OK` or `SENSOR-OK` in CrispLogo.

The schematics use P0 for SCL and P1 for SDA. The first four sensors
connect directly to 3.3 V, with 4.7 kΩ pull-ups. The SGP30 has a separate
1.8 V rail and a bidirectional I²C level shifter. The grounds join.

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
| TCS34725 | [BASIC](../examples/circuit/microbit-v2/tcs34725-ack.bas) | [BASIC](../examples/circuit/microbit-v2/tcs34725.bas) | [Logo](../examples/circuit/microbit-v2/tcs34725.lgo) | [Cowgol](../examples/circuit/microbit-v2/tcs34725.cow) | [Pascal](../examples/circuit/microbit-v2/tcs34725.p) |
| INA219 | [BASIC](../examples/circuit/microbit-v2/ina219-ack.bas) | [BASIC](../examples/circuit/microbit-v2/ina219.bas) | [Logo](../examples/circuit/microbit-v2/ina219.lgo) | [Cowgol](../examples/circuit/microbit-v2/ina219.cow) | [Pascal](../examples/circuit/microbit-v2/ina219.p) |
| MPU6050 | [BASIC](../examples/circuit/microbit-v2/mpu6050-ack.bas) | [BASIC](../examples/circuit/microbit-v2/mpu6050.bas) | [Logo](../examples/circuit/microbit-v2/mpu6050.lgo) | [Cowgol](../examples/circuit/microbit-v2/mpu6050.cow) | [Pascal](../examples/circuit/microbit-v2/mpu6050.p) |
| VEML7700 | [BASIC](../examples/circuit/microbit-v2/veml7700-ack.bas) | [BASIC](../examples/circuit/microbit-v2/veml7700.bas) | [Logo](../examples/circuit/microbit-v2/veml7700.lgo) | [Cowgol](../examples/circuit/microbit-v2/veml7700.cow) | [Pascal](../examples/circuit/microbit-v2/veml7700.p) |
| SGP30 | [BASIC](../examples/circuit/microbit-v2/sgp30-ack.bas) | [BASIC](../examples/circuit/microbit-v2/sgp30.bas) | [Logo](../examples/circuit/microbit-v2/sgp30.lgo) | [Cowgol](../examples/circuit/microbit-v2/sgp30.cow) | [Pascal](../examples/circuit/microbit-v2/sgp30.p) |

## Build and replay

Use the [micro:bit compiler and ACK setup](microbit-v2-i2c-peripherals.md#build-and-replay).
Run the build from CrispLib with the device name. Each language has its own
directory under the output directory.

```sh
tools/build-microbit-v2-circuit.sh /tmp/microbit-tcs34725 tcs34725
```

From CrispWright, pass one of the emitted language images to the verifier.
It compares two cold boots and holds each bus line low in turn. It also
makes the modeled device refuse its address while the bus stays wired,
then checks the returned address NACK. The replay checks both idle rail
voltages, open-drain pin release, standard-mode timing, register traffic, returned
bytes, and the device-specific faults in the table. Coverage is for the wired simulator.

```sh
node scripts/verify-crisplib-microbit-i2c-sensors.mjs tcs34725 /tmp/microbit-tcs34725/crispbasic/tcs34725.hex
```

For an edited CrispBASIC program, open the matching circuit and choose **Export
CrispLib firmware project…** with the corresponding micro:bit V2 device
profile. Build the extracted ZIP with `sh build.sh` and load
`build/crispbasic-result.json` into the same Code project.
[Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
