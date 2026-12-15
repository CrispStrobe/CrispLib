# TCS34725, INA219, MPU6050, VEML7700, and SGP30

The five drivers share one I²C interface. Each acquisition fills a
bounded sample of up to seven 16-bit words. The compact language
bindings return one octet at a time so the same source can preserve
0–65,535 and signed two’s-complement values, including −32,768.
A byte lookup reads the last sample without issuing another transfer.

## Choose a sensor

| Device API | Address | Fields in order | Setup and measurement |
| --- | --- | --- | --- |
| [TCS34725](circuit-api/tcs34725.md) | `0x29` | Clear, red, green, blue counts | Verify ID `0x44`. Configure 1× gain and 153.6 ms integration, then wait for the first conversion. Check AVALID and read all four channels in one burst. |
| [INA219](circuit-api/ina219.md) | `0x40`–`0x4F` | Signed shunt voltage code, unsigned bus-voltage register | Check that the configuration register responds. The driver uses the sensor’s acquisition settings as configured by the caller or at power-on. It reads shunt and bus registers separately. |
| [MPU6050](circuit-api/mpu6050.md) | `0x68` or `0x69` | Signed acceleration X/Y/Z, temperature, and gyro X/Y/Z codes | Verify WHO_AM_I `0x68`, wake the sensor, and set ±2 g and ±250 °/s. A single 14-byte burst captures all seven fields. |
| [VEML7700](circuit-api/veml7700.md) | `0x10` | ALS and white counts | Set 1× gain, 100 ms integration, and continuous measurement. Wait 110 ms before reading the two channels. |
| [SGP30](circuit-api/sgp30.md) | `0x58` | Raw H₂ and ethanol signals | Call the read operation directly. It sends `0x2050`, waits 25 ms, and checks both CRC-8 bytes before publishing either word. |

INA219 shunt codes use 10 µV per count. Bus voltage is
`(busWord div 8) × 4 mV`. Bit 1 is CNVR and bit 0 is OVF.
The two register reads can straddle consecutive conversions.
The MPU6050 settings give 16,384 counts per g, 131 counts per °/s,
and `code / 340 + 36.53 °C` for temperature.
SGP30 raw codes are sensor signals for part verification. The
datasheet describes a separate compensated air-quality measurement.
[TCS3472 datasheet](https://look.ams-osram.com/asset/c445632e-47db-4586-8b15-6b637d2dc915/TCS3472-DS000390.pdf) ·
[INA219 datasheet](https://www.ti.com/lit/ds/symlink/ina219.pdf) ·
[MPU6050 register map](https://invensense.tdk.com/wp-content/uploads/2015/02/MPU-6000-Register-Map.pdf) ·
[VEML7700 datasheet](https://www.vishay.com/docs/84286/veml7700.pdf) ·
[SGP30 datasheet](https://sensirion.com/file/datasheet_sgp30)

## Calls and return values

Use the named functions in the device references above. Each sensor
has a sample call and one byte reader per channel. Configure the sensor
with its begin call where provided, then take a sample and check its
return value before reading the channels. Pass byte index 0 for the
low byte and 1 for the high byte, regardless of wire order.

For C integrations, see the [shared driver declarations](../include/crisp/i2c_sensors.h).
Invalid arguments or a missing
sample return −1. A mismatched chip ID returns −7, a TCS34725
conversion that is still pending returns −8, and a bad SGP30 CRC
returns −9. Other errors come from the I²C transport, including
an address NACK (−3). Use the read status before consuming bytes.

To recover an unsigned word, calculate `high × 256 + low` in a
wide integer, or keep the octets when the language is limited to
16-bit signed arithmetic. For signed fields in a 16-bit integer,
use `(high − 256) × 256 + low` when `high ≥ 128`.

## Use the examples

In a build from the [Brickwright qualification branch](https://github.com/CrispStrobe/brickwright/tree/feat/crisplib-pico2-dedicated-i2c),
open **Circuit → Examples**, choose **CrispLib I²C
sensor snapshots**, and select **Pico** or **Pico 2** and a language.
Start the simulation and open the serial console. Both boards use GP5
for SCL and GP4 for SDA with 4.7 kΩ pull-ups to 3.3 V and a shared
ground. The SGP30 has a separate 1.8 V rail and bidirectional level
shifter. The other four sensors use the 3.3 V bus.

| Consumer | Native Pico replay program |
| --- | --- |
| ACK EM BASIC | [Sensor snapshots](../examples/circuit/pico-i2c/sensor-snapshots-ack.bas) |
| CrispBASIC | [Sensor snapshots](../examples/circuit/pico-i2c/sensor-snapshots.bas) |
| CrispLogo | [Sensor snapshots](../examples/circuit/pico-i2c/sensor-snapshots.lgo) |
| Cowgol | [Sensor snapshots](../examples/circuit/pico-i2c/sensor-snapshots.cow) |
| ACK Pascal | [Sensor snapshots](../examples/circuit/pico-i2c/sensor-snapshots.p) |

The Pico programs use named begin, sample, and cached-byte calls.
See each device page for its function signatures and examples.

The simulated stimuli come from the component parameters. The INA219
model supplies its shunt and bus registers from the fixture’s current,
resistance, and voltage values. The SGP30 model supplies fixed raw words.
The program checks representative cached bytes. The wired replay
compares the full transfers, including signed motion and shunt values
and unsigned counts above 32,767. The serial console reports
`SENSOR OK` when all five samples complete.

For native firmware, set up the [Pico toolchains](pico-gpio-peripherals.md#build-and-replay)
and build for your board.

```sh
tools/build-pico-circuit.sh sensor-snapshots /tmp/pico-sensors pico
tools/build-pico-circuit.sh sensor-snapshots /tmp/pico2-sensors pico2
```

From Brickwright, replay the matching firmware. Both suites check the
color-sensor chip ID and ready flag, both SGP30 CRC bytes, the I²C clock,
and the gas command-to-read delay. The program reports `SENSOR FAULT`
and a status code for those invalid replies. Use the matching sensor
snapshot profile in **Export CrispLib firmware project…** to rebuild an
edited CrispBASIC program.
[ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)

```sh
node scripts/verify-crisplib-sensor-snapshots.mjs pico /tmp/pico-sensors/crispbasic.uf2
node scripts/verify-crisplib-sensor-snapshots.mjs pico2 /tmp/pico2-sensors/crispbasic.elf
```

[Sensor C implementation](../c/core/i2c_sensors.c) ·
[C API and selector definitions](../include/crisp/i2c_sensors.h) ·
[CrispBASIC binding](../bindings/basic/i2c-sensors.bas) ·
[Uno fixture](https://github.com/CrispStrobe/brickwright/blob/main/overlay/scratch-gui/static/code-examples/crisplib-sensor-snapshots-bench.json) ·
[Pico fixture](https://github.com/CrispStrobe/brickwright/blob/main/overlay/scratch-gui/static/code-examples/crisplib-pico-sensor-snapshots-bench.json)

## Native STC89 sensor firmware

Use the [STC89 wiring, named API, sources, and replay guide](stc89-sensor-snapshots.md)
for individual Circuit examples in all five languages.

## Native W65C22 sensor ROMs

The 1 MHz W65C02 reads the same five parts through the W65C22 in
Brickwright's wired simulator. The Eater ROMs use VIA `$6000` and
the ACIA console. The ACK ROMs use G-Pascal VIA `$7FF0` and the
PA1 serial console. [W65C22 memory maps and build tools](w65c22-i2c.md)

Wire PB6 to SCL and PB7 to SDA. Use one 4.7 kΩ pull-up per bus line
to the 3.3 V rail and share ground. The provider uses port B and
Timer 2. A 5 V VIA installation needs voltage-compatible interfacing
to the 3.3 V sensor bus. Use a breakout with a regulator and level
translation for the modeled SGP30. A bare SGP30 requires a nominal
1.8 V supply and matching I²C levels.
[W65C22 datasheet](https://www.westerndesigncenter.com/wdc/documentation/w65c22.pdf) ·
[SGP30 datasheet](https://sensirion.com/file/datasheet_sgp30)

The wired Brickwright replay measured VEML7700 clock periods of
45–91 µs (about 11.0–22.2 kHz) across both VIA maps and all five ROMs.
That range meets the device's 10 kHz minimum. The replay checks
configuration writes, register reads, and clocks across byte boundaries.
Physical-board testing is deferred.
[VEML7700 datasheet](https://www.vishay.com/docs/84286/veml7700.pdf)

| Consumer | Native 65C02 source | Initialization and sensor calls |
| --- | --- | --- |
| ACK EM BASIC | [Sensor snapshots](../examples/circuit/via-i2c/sensor-snapshots-ack.bas) | Call `clbviai2cinit(R%)` once. Use `CALL clbcircuit(OP%,A%,B%,C%,D%,R%)`. |
| CrispBASIC | [Sensor snapshots](../examples/circuit/via-i2c/sensor-snapshots.bas) | The startup wrapper initializes the provider. Use `FNclcircuit(service,a,b,c,d)`. |
| CrispLogo | [Sensor snapshots](../examples/circuit/via-i2c/sensor-snapshots.lgo) | The startup wrapper initializes the provider. Use `(clcircuit service a b c d)`. |
| Cowgol | [Sensor snapshots](../examples/circuit/via-i2c/sensor-snapshots.cow) | Include `circuit.coh` and use `ClCircuit(service,a,b,c,d)`. The startup wrapper initializes the provider and the Cowgol C backend links to 65C02 machine code. |
| ACK Pascal | [Sensor snapshots](../examples/circuit/via-i2c/sensor-snapshots.p) | Call the external `crisp_w65c22_i2c_circuit_init` once, then use `clcircuit(service,a,b,c,d)`. |

The [VIA sensor Circuit provider](../c/ports/w65c22/i2c-sensor-circuit.c)
links to the [VIA transport](../c/ports/w65c22/i2c.c) and the existing
[sensor drivers](../c/core/i2c_sensors.c). It selects the sensor Circuit
services when building the `sensor-snapshots` ROM. The other five-device
I²C ROM selects the expander, display, RTC, DAC, and EEPROM provider.
For sensor services 36 and 37, pass `1807` as `packedPins`
(`14 × 128 + 15`). Service 38 reads the cache with zero-based field
and byte indices, as described above. Service 4 provides a synchronous
millisecond wait.

For example, to read the TCS34725, call service 36 and then service 37
with arguments `1807, 41, 1, 0`. After each call returns zero, use
service 38 with `0, 0, 0, 0` and `0, 1, 0, 0` to read the low and high
octets of its clear channel. The complete programs check all returned
bytes and verify that a failed acquisition clears the previous sample.

Build with the environment variables in the
[W65C22 I²C build guide](w65c22-i2c.md#build-and-replay), then run the
replays from the Brickwright revision linked below.

```sh
tools/build-w65c22-i2c-examples.sh /tmp/crisplib-via-sensors sensor-snapshots
```

```sh
for rom in crispbasic logo cowgol; do
  node scripts/verify-crisplib-via-sensors.mjs eater "/tmp/crisplib-via-sensors/$rom.rom"
done
for rom in ack-basic pascal; do
  node scripts/verify-crisplib-via-sensors.mjs gpascal "/tmp/crisplib-via-sensors/$rom.rom"
done
```

The verifier decodes the I²C traffic, checks the programmed conversion
delays, and replays incorrect chip ID, pending conversion, and separate
corruptions of the two SGP30 CRC octets. It also checks that the controller
releases both lines after each fault.
[Brickwright verification and ROM hashes](https://github.com/CrispStrobe/brickwright/blob/a0adf97258d37a9dc7f41d4c5751d766dcfdef65/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#native-65c02-sensor-snapshots)

## Native STM32 sensor firmware

For a short program with device-specific operations, start with the [TCS34725 quick start](peripheral-apis.md#quick-start-with-the-tcs34725).

In Brickwright, open **Circuit → Examples** and search for **sensor
snapshots**. Select the STM32F030 or STM32G030 card for your language and
switch to **Sim mode**. Watch the serial console for `SENSOR OK` after
the firmware validates all five sensors. The board-specific cards include
their wiring and prebuilt flash images.

Wire PA0 to SCL and PA1 to SDA. Use one 4.7 kΩ pull-up per line to
3.3 V, with a common ground. PA9 is USART1 TX at 115200 baud, 8-N-1.
The SGP30 fixture represents a breakout with a regulator and I²C level
translation. Use the specified 1.8 V supply and I²C levels for a bare
SGP30. [SGP30 datasheet](https://sensirion.com/file/datasheet_sgp30)

Startup initializes the [STM32 Circuit port](../c/ports/stm32f030/i2c-snapshot-circuit.c)
and its [GPIO and TIM14 transport](../c/ports/stm32f030/i2c-pins.h). Pass
`packedPins = 1` to services 36 and 37. For example, initialize the
TCS34725 with `36,1,41,1,0`, then take a snapshot with `37,1,41,1,0`.
Use `38,0,0,0,0` and `38,0,1,0,0` to read the low and high octets
of clear light. On this fixture they are 80 and 195, or 50,000 counts.
Service 4 accepts milliseconds as its first argument and zeroes for the
remaining arguments. [All sensor operations and return codes](#calls-and-return-values)

| Language | Read a configured TCS34725 | Complete STM32 example |
| --- | --- | --- |
| ACK EM BASIC | Set `OP%=37:A%=1:B%=41:C%=1:D%=0` and `CALL clbcircuit(OP%,A%,B%,C%,D%,R%)`. | [ACK EM BASIC](../examples/circuit/stm32f030/sensor-snapshots-ack.bas) |
| CrispBASIC | `result% = FNclcircuit(37,1,41,1,0)` | [CrispBASIC](../examples/circuit/stm32f030/sensor-snapshots.bas) |
| CrispLogo | `make "result (clcircuit 37 1 41 1 0)` | [CrispLogo](../examples/circuit/stm32f030/sensor-snapshots.lgo) |
| Cowgol | `var result := ClCircuit(37, 1, 41, 1, 0);` | [Cowgol](../examples/circuit/stm32f030/sensor-snapshots.cow) |
| ACK Pascal | `result := clcircuit(37, 1, 41, 1, 0);` | [ACK Pascal](../examples/circuit/stm32f030/sensor-snapshots.p) |

Use the [STM32 compiler setup](stm32f030-spi-sensors.md#build-and-verify)
for both boards. The replay verifies every sample byte and checks that
the firmware reports the correct error and clears stale data on a wrong
ID, a pending conversion, and either corrupt SGP30 CRC octet. It also
checks open-drain pin modes, the sensor warm-up waits, and the VEML7700's
10–100 kHz Standard-mode clock range. Qualification uses the wired
simulator. [VEML7700 datasheet](https://www.vishay.com/docs/84286/veml7700.pdf)

```sh
# In CrispLib
for target in stm32f030 stm32g030; do
  tools/build-stm32f030-circuit.sh sensor-snapshots "/tmp/sensors-$target" "$target"
done

# In Brickwright
for target in stm32f030 stm32g030; do
  for consumer in ack-basic crispbasic logo cowgol pascal; do
    node scripts/verify-crisplib-sensor-snapshots.mjs "$target" "/tmp/sensors-$target/$consumer.bin"
  done
done
```
