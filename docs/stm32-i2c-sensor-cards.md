# Individual I²C sensors on STM32F030 and STM32G030

In a build from the [Brickwright qualification branch](https://github.com/CrispStrobe/brickwright/tree/feat/crisplib-pico2-dedicated-i2c),
open **Circuit → Examples** and search for the part number. Choose
**STM32F030** or **STM32G030**, then select a language. Start the simulator
and open the serial console. INA219, MPU6050, VEML7700, and SGP30 report
`SENSOR OK`, or `SENSOR-OK` in CrispLogo. BH1750 reports `BUS OK`, or
`BUS-OK` in CrispLogo.

PA0 is SCL and PA1 is SDA. Pass 0 and 1 to the named library functions.
Both lines have 4.7 kΩ pull-ups to 3.3 V. SGP30 uses a separate 1.8 V
sensor rail behind a bidirectional I²C level shifter. The grounds join.
The adapter uses TIM14 for bit timing and USART1 on PA9 for the
completion message.

| Device API | Address | What the example checks |
| --- | --- | --- |
| [INA219](circuit-api/ina219.md) | `0x40` | Read the signed shunt code and the 4 mV-step bus-voltage register. |
| [MPU6050](circuit-api/mpu6050.md) | `0x68` | Read acceleration, temperature, and gyro in one burst. Check the chip ID. |
| [VEML7700](circuit-api/veml7700.md) | `0x10` | Read ALS and white counts after integration. Check that the clock period stays at or below 100 µs. |
| [SGP30](circuit-api/sgp30.md) | `0x58` | Read raw hydrogen and ethanol signals after the measurement delay. Check both CRC bytes. |
| [BH1750](circuit-api/bh1750.md) | `0x5C` | Wait for the high-resolution measurement and read both bytes of 40,000 lux. |

## Source examples

Each device reference documents its named functions, arguments, return values,
and example calls for all five languages. The programs below use the same APIs
and check the result against the circuit’s sensor settings.

| Device | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| INA219 | [BASIC](../examples/circuit/stm32f030/ina219-ack.bas) | [BASIC](../examples/circuit/stm32f030/ina219.bas) | [Logo](../examples/circuit/stm32f030/ina219.lgo) | [Cowgol](../examples/circuit/stm32f030/ina219.cow) | [Pascal](../examples/circuit/stm32f030/ina219.p) |
| MPU6050 | [BASIC](../examples/circuit/stm32f030/mpu6050-ack.bas) | [BASIC](../examples/circuit/stm32f030/mpu6050.bas) | [Logo](../examples/circuit/stm32f030/mpu6050.lgo) | [Cowgol](../examples/circuit/stm32f030/mpu6050.cow) | [Pascal](../examples/circuit/stm32f030/mpu6050.p) |
| VEML7700 | [BASIC](../examples/circuit/stm32f030/veml7700-ack.bas) | [BASIC](../examples/circuit/stm32f030/veml7700.bas) | [Logo](../examples/circuit/stm32f030/veml7700.lgo) | [Cowgol](../examples/circuit/stm32f030/veml7700.cow) | [Pascal](../examples/circuit/stm32f030/veml7700.p) |
| SGP30 | [BASIC](../examples/circuit/stm32f030/sgp30-ack.bas) | [BASIC](../examples/circuit/stm32f030/sgp30.bas) | [Logo](../examples/circuit/stm32f030/sgp30.lgo) | [Cowgol](../examples/circuit/stm32f030/sgp30.cow) | [Pascal](../examples/circuit/stm32f030/sgp30.p) |
| BH1750 | [BASIC](../examples/circuit/stm32f030/bh1750-ack.bas) | [BASIC](../examples/circuit/stm32f030/bh1750.bas) | [Logo](../examples/circuit/stm32f030/bh1750.lgo) | [Cowgol](../examples/circuit/stm32f030/bh1750.cow) | [Pascal](../examples/circuit/stm32f030/bh1750.p) |

## Build and replay

Use the [STM32 compiler and ACK setup](stm32-i2c-peripherals.md#build-and-replay).
Run the build from CrispLib with the device and board you want.

```sh
tools/build-stm32f030-circuit.sh mpu6050 /tmp/stm32f030-mpu6050 stm32f030
tools/build-stm32f030-circuit.sh mpu6050 /tmp/stm32g030-mpu6050 stm32g030
```

From Brickwright, pass one of the emitted language images to the verifier.
It compares two cold boots and checks register traffic, returned data, clock
timing, sensor voltage, and pin release. Each device also runs with an
address NACK, held SCL, and held SDA. MPU6050 adds a wrong ID, and SGP30
corrupts the two CRC bytes separately. Coverage is for the wired simulator.

```sh
node scripts/verify-crisplib-stm32-i2c-sensors.mjs stm32f030 mpu6050 /tmp/stm32f030-mpu6050/crispbasic.bin
node scripts/verify-crisplib-stm32-i2c-sensors.mjs stm32g030 mpu6050 /tmp/stm32g030-mpu6050/crispbasic.bin
```

For an edited CrispBASIC program, open the matching circuit and choose **Export
CrispLib firmware project…** with the corresponding board and sensor profile.
Build the extracted ZIP with `sh build.sh` and load `build/crispbasic-result.json`
back into the same Code project. [Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
