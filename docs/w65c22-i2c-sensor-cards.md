# Individual I²C sensors on the 65C02 / W65C22

To read all five sensors on one schematic, choose **CrispLib I²C sensor
snapshots**. [Combined workbench and source](w65c22-i2c-workbenches.md).

Open **Circuit → Examples** in a build from the [CrispWright qualification branch](https://github.com/CrispStrobe/crispwright/tree/feat/crisplib-pico2-dedicated-i2c).
Search for the part number, choose **6502 Breadboard**, and select a language.
Start the simulator and open the serial console.
Success prints `SENSOR OK` or `SENSOR-OK` in CrispLogo.

CrispLib pin 14 is W65C22 PB6 (SCL). Pin 15 is PB7 (SDA).
The VIA uses 5 V pull-ups. A bidirectional level shifter connects the
VIA to the sensor bus. TCS34725, INA219, MPU6050, and VEML7700 use a
3.3 V sensor rail. The SGP30 uses 1.8 V. All grounds join.

CrispBASIC, CrispLogo, and Cowgol run with the VIA at `$6000` and the
ACIA at `$5000` on Eater. ACK EM BASIC and ACK Pascal use the G-Pascal
VIA at `$7FF0` and the PA1 serial output. CrispWright chooses the memory
map when you select a language. [W65C22 bus wiring](w65c22-i2c.md)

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
| TCS34725 | [BASIC](../examples/circuit/via-i2c/tcs34725-ack.bas) | [BASIC](../examples/circuit/via-i2c/tcs34725.bas) | [Logo](../examples/circuit/via-i2c/tcs34725.lgo) | [Cowgol](../examples/circuit/via-i2c/tcs34725.cow) | [Pascal](../examples/circuit/via-i2c/tcs34725.p) |
| INA219 | [BASIC](../examples/circuit/via-i2c/ina219-ack.bas) | [BASIC](../examples/circuit/via-i2c/ina219.bas) | [Logo](../examples/circuit/via-i2c/ina219.lgo) | [Cowgol](../examples/circuit/via-i2c/ina219.cow) | [Pascal](../examples/circuit/via-i2c/ina219.p) |
| MPU6050 | [BASIC](../examples/circuit/via-i2c/mpu6050-ack.bas) | [BASIC](../examples/circuit/via-i2c/mpu6050.bas) | [Logo](../examples/circuit/via-i2c/mpu6050.lgo) | [Cowgol](../examples/circuit/via-i2c/mpu6050.cow) | [Pascal](../examples/circuit/via-i2c/mpu6050.p) |
| VEML7700 | [BASIC](../examples/circuit/via-i2c/veml7700-ack.bas) | [BASIC](../examples/circuit/via-i2c/veml7700.bas) | [Logo](../examples/circuit/via-i2c/veml7700.lgo) | [Cowgol](../examples/circuit/via-i2c/veml7700.cow) | [Pascal](../examples/circuit/via-i2c/veml7700.p) |
| SGP30 | [BASIC](../examples/circuit/via-i2c/sgp30-ack.bas) | [BASIC](../examples/circuit/via-i2c/sgp30.bas) | [Logo](../examples/circuit/via-i2c/sgp30.lgo) | [Cowgol](../examples/circuit/via-i2c/sgp30.cow) | [Pascal](../examples/circuit/via-i2c/sgp30.p) |

## Build and replay

Set up the [65C02 toolchain](w65c22-i2c.md#build-and-replay), then
run the build from CrispLib with the device name. Each language produces
a separate 32 KiB ROM in the output directory.

```sh
tools/build-w65c22-i2c-examples.sh /tmp/via-tcs34725 tcs34725
```

From CrispWright, pass one of the emitted ROMs and its memory map to
the verifier. It repeats a cold boot, injects an address NACK, and holds
each bus line low in its own run. It checks wire traffic, timing, pin
release, and device-specific faults. Coverage is for the wired simulator.

```sh
node scripts/verify-crisplib-via-i2c-sensors.mjs eater tcs34725 /tmp/via-tcs34725/crispbasic.rom
node scripts/verify-crisplib-via-i2c-sensors.mjs gpascal tcs34725 /tmp/via-tcs34725/ack-basic.rom
```

For an edited CrispBASIC program, open the matching circuit and choose
**Export CrispLib firmware project…** with the corresponding W65C22 profile.
Build the extracted ZIP with `sh build.sh` and load
`build/crispbasic-result.json` into the same Code project.
[Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
