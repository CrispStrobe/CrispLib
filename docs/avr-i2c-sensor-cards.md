# Individual I²C sensors on Uno R3 and classic Nano

In a build from the [CrispWright qualification branch](https://github.com/CrispStrobe/crispwright/tree/feat/crisplib-pico2-dedicated-i2c),
open **Circuit → Examples** and search for the part number. Choose **Arduino Uno**
or **Arduino Nano**, then select a language. Start the simulator and open the
serial console. Success prints `SENSOR OK`, or `SENSOR-OK` in CrispLogo.

The same 16 MHz ATmega328P firmware runs on both boards. A5 is SCL and A4 is
SDA. Pass pin numbers 19 and 18 to the named library functions. The controller
bus uses 4.7 kΩ pull-ups to 5 V. Each sensor has a bidirectional I²C level
shifter and a separate supply with common ground. The SGP30 sensor rail is
1.8 V. The other four sensor rails are 3.3 V.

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
| TCS34725 | [BASIC](../examples/circuit/atmega328p/tcs34725-ack.bas) | [BASIC](../examples/circuit/atmega328p/tcs34725.bas) | [Logo](../examples/circuit/atmega328p/tcs34725.lgo) | [Cowgol](../examples/circuit/atmega328p/tcs34725.cow) | [Pascal](../examples/circuit/atmega328p/tcs34725.p) |
| INA219 | [BASIC](../examples/circuit/atmega328p/ina219-ack.bas) | [BASIC](../examples/circuit/atmega328p/ina219.bas) | [Logo](../examples/circuit/atmega328p/ina219.lgo) | [Cowgol](../examples/circuit/atmega328p/ina219.cow) | [Pascal](../examples/circuit/atmega328p/ina219.p) |
| MPU6050 | [BASIC](../examples/circuit/atmega328p/mpu6050-ack.bas) | [BASIC](../examples/circuit/atmega328p/mpu6050.bas) | [Logo](../examples/circuit/atmega328p/mpu6050.lgo) | [Cowgol](../examples/circuit/atmega328p/mpu6050.cow) | [Pascal](../examples/circuit/atmega328p/mpu6050.p) |
| VEML7700 | [BASIC](../examples/circuit/atmega328p/veml7700-ack.bas) | [BASIC](../examples/circuit/atmega328p/veml7700.bas) | [Logo](../examples/circuit/atmega328p/veml7700.lgo) | [Cowgol](../examples/circuit/atmega328p/veml7700.cow) | [Pascal](../examples/circuit/atmega328p/veml7700.p) |
| SGP30 | [BASIC](../examples/circuit/atmega328p/sgp30-ack.bas) | [BASIC](../examples/circuit/atmega328p/sgp30.bas) | [Logo](../examples/circuit/atmega328p/sgp30.lgo) | [Cowgol](../examples/circuit/atmega328p/sgp30.cow) | [Pascal](../examples/circuit/atmega328p/sgp30.p) |

## Build and replay

Use the [AVR compiler and ACK setup](atmega328p-i2c-peripherals.md#build-and-replay).
Build from CrispLib with the device name. Both boards use the result.

```sh
tools/build-atmega328p-circuit.sh /tmp/avr-tcs34725 tcs34725
tools/build-atmega328p-ack-circuit.sh tcs34725 /tmp/avr-tcs34725
```

From CrispWright, pass one of the emitted language images to the verifier.
It compares two cold boots and checks the register traffic, returned data,
clock timing, sensor-side voltage, and pin release. Each device also runs
with an address NACK, held SCL, and held SDA. TCS34725 adds wrong ID and
not-ready replies, MPU6050 adds a wrong ID, and SGP30 corrupts the two CRC
bytes in separate runs. Coverage is for the wired simulator.

```sh
node scripts/verify-crisplib-avr-i2c-sensors.mjs uno tcs34725 /tmp/avr-tcs34725/crispbasic.hex
node scripts/verify-crisplib-avr-i2c-sensors.mjs nano tcs34725 /tmp/avr-tcs34725/crispbasic.hex
```

To edit CrispBASIC, open the matching circuit and choose **Export CrispLib
firmware project…** with the corresponding board and sensor profile. Build
the extracted ZIP with `sh build.sh` and load `build/crispbasic-result.json`
back into the same Code project. [Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
