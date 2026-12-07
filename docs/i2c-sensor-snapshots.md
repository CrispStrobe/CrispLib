# TCS34725, INA219, MPU6050, VEML7700, and SGP30

The five drivers share one I²C interface. Each acquisition fills a
bounded sample of up to seven 16-bit words. The compact language
bindings return one octet at a time so the same source can preserve
0–65,535 and signed two’s-complement values, including −32,768.
A byte lookup reads the last sample without issuing another transfer.

## Choose a sensor

| Kind | Address | Fields in order | Setup and measurement |
| --- | --- | --- | --- |
| 1 · TCS34725 | `0x29` | Clear, red, green, blue counts | Verify ID `0x44`. Configure 1× gain and 153.6 ms integration, then wait for the first conversion. Check AVALID and read all four channels in one burst. |
| 2 · INA219 | `0x40`–`0x4F` | Signed shunt voltage code, unsigned bus-voltage register | Check that the configuration register responds. The driver uses the sensor’s acquisition settings as configured by the caller or at power-on. It reads shunt and bus registers separately. |
| 3 · MPU6050 | `0x68` or `0x69` | Signed acceleration X/Y/Z, temperature, and gyro X/Y/Z codes | Verify WHO_AM_I `0x68`, wake the sensor, and set ±2 g and ±250 °/s. A single 14-byte burst captures all seven fields. |
| 4 · VEML7700 | `0x10` | ALS and white counts | Set 1× gain, 100 ms integration, and continuous measurement. Wait 110 ms before reading the two channels. |
| 5 · SGP30 | `0x58` | Raw H₂ and ethanol signals | Call the read operation directly. It sends `0x2050`, waits 25 ms, and checks both CRC-8 bytes before publishing either word. |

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

| C routine | Compact service and arguments | Contract |
| --- | --- | --- |
| `crisp_sensor_init(bus, kind, address)` | 36 with `packedPins,address,kind,0` | Configure or probe kinds 1–4. Returns 0 on success. |
| `crisp_sensor_read(bus, kind, address, &sample)` | 37 with `packedPins,address,kind,0` | Acquire one sample. Returns 0 and fills the words and count. A failed acquisition clears the count. The compact interface also clears its cache at initialization. |
| `crisp_sensor_byte(&sample, field, byte)` | 38 with `field,byte,0,0` | Return 0–255. Field indices start at zero. Byte 0 is low and byte 1 is high, regardless of wire order. |

`packedPins = SCL × 128 + SDA`. Invalid arguments or a missing
sample return −1. A mismatched chip ID returns −7, a TCS34725
conversion that is still pending returns −8, and a bad SGP30 CRC
returns −9. Other errors come from the I²C transport, including
an address NACK (−3). Use the read status before consuming bytes.

To recover an unsigned word, calculate `high × 256 + low` in a
wide integer, or keep the octets when the language is limited to
16-bit signed arithmetic. For signed fields in a 16-bit integer,
use `(high − 256) × 256 + low` when `high ≥ 128`.

## Use the examples

In Brickwright, open **Circuit → Examples** and search for the sensor
name. Choose the language, then open **Code → Run in Circuit**.
The Uno fixture uses SCL A5 and SDA A4. The Pico firmware uses
GP5/GP4. Both fixtures use two 4.7 kΩ pull-ups to a 3.3 V rail and a
common ground. The circuits have only one device at each address.
The fixture powers the SGP30 module at its modeled breakout input.
A bare SGP30 requires its datasheet’s 1.8 V supply and I²C levels.

| Consumer | Native Pico program | Calling syntax |
| --- | --- | --- |
| ACK EM BASIC | [Sensor snapshots](../examples/circuit/pico-i2c/sensor-snapshots-ack.bas) | `CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)` with integer variables. |
| CrispBASIC | [Sensor snapshots](../examples/circuit/pico-i2c/sensor-snapshots.bas) | `FNclcircuit(service,a,b,c,d)` in firmware. In the editor, use `FNclsensorinit(pins%,address%,kind%)`, `FNclsensorread(pins%,address%,kind%)`, and `FNclsensorbyte(field%,byte%)`. |
| CrispLogo | [Sensor snapshots](../examples/circuit/pico-i2c/sensor-snapshots.lgo) | `(clcircuit service a b c d)`. |
| Cowgol | [Sensor snapshots](../examples/circuit/pico-i2c/sensor-snapshots.cow) | Include `circuit.coh` and call `ClCircuit(service,a,b,c,d)`. |
| ACK Pascal | [Sensor snapshots](../examples/circuit/pico-i2c/sensor-snapshots.p) | Declare and call the external integer function `clcircuit(service,a,b,c,d)`. |

The simulated stimuli come from the component parameters. The INA219
model supplies its shunt and bus registers from the fixture’s current,
resistance, and voltage values. The SGP30 model supplies fixed raw words.
The firmware verifies all returned octets, including negative
motion and shunt values and unsigned counts above 32,767. The Pico
replay checks the repeated starts and confirms that the SGP30 command
and reply occupy separate transactions with the required delay.

For native firmware, set `PROGRAM=sensor-snapshots` in the
[Pico SDK or ACK build commands](pico-i2c.md#build-with-pico-sdk).
Replay each UF2 from the Brickwright checkout.

```sh
node scripts/verify-crisplib-sensor-firmware.mjs /path/to/firmware.uf2
```

[Sensor C implementation](../c/core/i2c_sensors.c) ·
[C API and selector definitions](../include/crisp/i2c_sensors.h) ·
[CrispBASIC binding](../bindings/basic/i2c-sensors.bas) ·
[Uno fixture](https://github.com/CrispStrobe/brickwright/blob/main/overlay/scratch-gui/static/code-examples/crisplib-sensor-snapshots-bench.json) ·
[Pico fixture](https://github.com/CrispStrobe/brickwright/blob/main/overlay/scratch-gui/static/code-examples/crisplib-pico-sensor-snapshots-bench.json)
