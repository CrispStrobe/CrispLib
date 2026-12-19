# Native STC89C52RC I²C sensor snapshots

[Combined workbenches on STC89](stc89-i2c-workbenches.md).

Open **Circuit → Examples** in CrispWright and search for the sensor name.
Choose **STC89C52RC** and a language, then start the simulation. On a
successful read the serial console shows `SENSOR OK`, `SENSOR-OK` in
CrispLogo, or `SENSOR 0` in ACK EM BASIC.

Connect P1.6 to SCL and P1.7 to SDA. The STC89 runs at 22.1184 MHz in
12T mode. Each controller-side line has a 4.7 kΩ pull-up to 5 V.
The bidirectional translator shares ground with the controller and the
sensor. The sensor-side supply is 3.3 V except for the bare SGP30
fixture, which uses 1.8 V.

The device references describe each function, arguments, return values
and examples in all five languages. In these native programs pass 6
for SCL, 7 for SDA, and the seven-bit address below. Read the cached
bytes only after the sample call succeeds. The examples also verify
that a sample request with an invalid address clears the previous result.

| Device API | Address | What the example checks |
| --- | --- | --- |
| [TCS34725](circuit-api/tcs34725.md) | `0x29` | Clear count 50,000 and blue count 65,535. Checks chip ID and conversion-ready state. |
| [INA219](circuit-api/ina219.md) | `0x40` | Shunt register 0xFB1E (−1,250 counts, or −12.5 mV) and bus register 0x2582 (4.8 V with CNVR set). |
| [MPU6050](circuit-api/mpu6050.md) | `0x68` | Acceleration X 0x1000 and Y 0xE000, and the high byte of gyro Y. Verifies the 14-byte burst. |
| [VEML7700](circuit-api/veml7700.md) | `0x10` | ALS count 40,000 and white count 25,600 after the first integration period. |
| [SGP30](circuit-api/sgp30.md) | `0x58` | Raw H₂ 0x2600 and ethanol 0x1A00. Each word passes its own CRC check. |

## Source and build

| Device | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| TCS34725 | [BASIC](../examples/circuit/stc89/tcs34725-ack.bas) | [BASIC](../examples/circuit/stc89/tcs34725.bas) | [Logo](../examples/circuit/stc89/tcs34725.lgo) | [Cowgol](../examples/circuit/stc89/tcs34725.cow) | [Pascal](../examples/circuit/stc89/tcs34725.p) |
| INA219 | [BASIC](../examples/circuit/stc89/ina219-ack.bas) | [BASIC](../examples/circuit/stc89/ina219.bas) | [Logo](../examples/circuit/stc89/ina219.lgo) | [Cowgol](../examples/circuit/stc89/ina219.cow) | [Pascal](../examples/circuit/stc89/ina219.p) |
| MPU6050 | [BASIC](../examples/circuit/stc89/mpu6050-ack.bas) | [BASIC](../examples/circuit/stc89/mpu6050.bas) | [Logo](../examples/circuit/stc89/mpu6050.lgo) | [Cowgol](../examples/circuit/stc89/mpu6050.cow) | [Pascal](../examples/circuit/stc89/mpu6050.p) |
| VEML7700 | [BASIC](../examples/circuit/stc89/veml7700-ack.bas) | [BASIC](../examples/circuit/stc89/veml7700.bas) | [Logo](../examples/circuit/stc89/veml7700.lgo) | [Cowgol](../examples/circuit/stc89/veml7700.cow) | [Pascal](../examples/circuit/stc89/veml7700.p) |
| SGP30 | [BASIC](../examples/circuit/stc89/sgp30-ack.bas) | [BASIC](../examples/circuit/stc89/sgp30.bas) | [Logo](../examples/circuit/stc89/sgp30.lgo) | [Cowgol](../examples/circuit/stc89/sgp30.cow) | [Pascal](../examples/circuit/stc89/sgp30.p) |

Configure the [STC89 toolchains](stc89-circuit.md#build), then build
one or more images. The VEML7700 profile also needs a host C preprocessor
and uses the ACK assembler or SDAS8051, depending on the selected compiler.

```sh
for device in tcs34725 ina219 mpu6050 veml7700 sgp30; do
  tools/build-stc89-circuit.sh "/tmp/stc89-$device" "$device"
done
```

To build an edited CrispBASIC program, open its circuit in CrispWright,
load its source in Code, and choose **Export CrispLib firmware project…**.
Extract the ZIP and run `sh build.sh`. Choose **Load rebuilt CrispLib
firmware…** and select `build/crispbasic-result.json` in the same project.

## Simulated behavior

From a CrispWright checkout, pass the sensor name and the Intel HEX
image to the replay. It checks I²C frames, clock timing, bus release,
sensor-side voltage and the firmware result. Each image runs twice from
cold boot and once with the sensor withholding its address ACK. The
TCS34725 and MPU6050 also run with an incorrect ID, the TCS34725 with
a conversion still pending, and the SGP30 with each word’s CRC corrupted.

```sh
node scripts/verify-crisplib-stc89-sensors.mjs veml7700 /tmp/stc89-veml7700/crispbasic/veml7700.ihx
```

The [STC89 provider](../c/ports/stc89/i2c-snapshot.h) stores only the raw
bytes for the selected sensor. The [VEML7700 transport](../c/ports/stc89/i2c-transfer.S)
uses bit-addressed 8051 instructions to meet the sensor’s minimum 10 kHz
clock rate. The longest simulated VEML7700 clock cycle across the five
images was 45.8 μs. Physical-board qualification, including the STC89’s
quasi-bidirectional port rise behavior, remains pending.
[Sensor datasheets](i2c-sensor-snapshots.md#choose-a-sensor)
