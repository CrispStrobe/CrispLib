# Individual I²C sensors on Pico and Pico 2

Open **Circuit → Examples** in a build from the [Brickwright qualification branch](https://github.com/CrispStrobe/brickwright/tree/feat/crisplib-pico2-dedicated-i2c).
Search for the part number, choose **Pico** or **Pico 2**, and select a language.
Start the simulator and open the serial console.
Success prints `SENSOR OK`, `SENSOR-OK` in CrispLogo, or `SENSOR 0` in ACK EM BASIC.

The schematics use GP5 for SCL and GP4 for SDA. The first four sensors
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
| TCS34725 | [BASIC](../examples/circuit/pico-i2c/tcs34725-ack.bas) | [BASIC](../examples/circuit/pico-i2c/tcs34725.bas) | [Logo](../examples/circuit/pico-i2c/tcs34725.lgo) | [Cowgol](../examples/circuit/pico-i2c/tcs34725.cow) | [Pascal](../examples/circuit/pico-i2c/tcs34725.p) |
| INA219 | [BASIC](../examples/circuit/pico-i2c/ina219-ack.bas) | [BASIC](../examples/circuit/pico-i2c/ina219.bas) | [Logo](../examples/circuit/pico-i2c/ina219.lgo) | [Cowgol](../examples/circuit/pico-i2c/ina219.cow) | [Pascal](../examples/circuit/pico-i2c/ina219.p) |
| MPU6050 | [BASIC](../examples/circuit/pico-i2c/mpu6050-ack.bas) | [BASIC](../examples/circuit/pico-i2c/mpu6050.bas) | [Logo](../examples/circuit/pico-i2c/mpu6050.lgo) | [Cowgol](../examples/circuit/pico-i2c/mpu6050.cow) | [Pascal](../examples/circuit/pico-i2c/mpu6050.p) |
| VEML7700 | [BASIC](../examples/circuit/pico-i2c/veml7700-ack.bas) | [BASIC](../examples/circuit/pico-i2c/veml7700.bas) | [Logo](../examples/circuit/pico-i2c/veml7700.lgo) | [Cowgol](../examples/circuit/pico-i2c/veml7700.cow) | [Pascal](../examples/circuit/pico-i2c/veml7700.p) |
| SGP30 | [BASIC](../examples/circuit/pico-i2c/sgp30-ack.bas) | [BASIC](../examples/circuit/pico-i2c/sgp30.bas) | [Logo](../examples/circuit/pico-i2c/sgp30.lgo) | [Cowgol](../examples/circuit/pico-i2c/sgp30.cow) | [Pascal](../examples/circuit/pico-i2c/sgp30.p) |

## Build and replay

Set up the [Pico SDK and compilers](pico-gpio-peripherals.md#build-and-replay).
Run the build from CrispLib. Change the part name to build another example.

```sh
tools/build-pico-circuit.sh tcs34725 /tmp/pico-tcs34725 pico
tools/build-pico-circuit.sh tcs34725 /tmp/pico2-tcs34725 pico2
```

From Brickwright, pass one of the emitted language images to the verifier.
It compares two cold boots and simulates an address NACK for every sensor.
The TCS34725, MPU6050, and SGP30 also run the fault cases in the table.
The verifier checks signal timing, register traffic, returned bytes,
and that the controller releases SCL and SDA. This is simulator coverage.

```sh
node scripts/verify-crisplib-pico-i2c-sensors.mjs tcs34725 /tmp/pico-tcs34725/crispbasic.uf2 --pico
node scripts/verify-crisplib-pico-i2c-sensors.mjs tcs34725 /tmp/pico2-tcs34725/crispbasic.elf
```

To edit CrispBASIC, open the matching circuit and choose **Export CrispLib
firmware project…** with the corresponding board and sensor profile. Build
the extracted ZIP with `sh build.sh` and load `build/crispbasic-result.json`
back into the same Code project. [Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
