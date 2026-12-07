# Native Pico BMP280 and RC servo

The example uses a Raspberry Pi Pico to read a BMP280 over I²C and
drive a servo with timed pulses on one GPIO. ACK EM BASIC, CrispBASIC,
CrispLogo, Cowgol, and ACK Pascal all build to RP2040 UF2. Qualification
covers the wired Brickwright simulator.

## Circuit and build

Connect BMP280 SCL to GP5 and SDA to GP4, with one 4.7 kΩ pull-up to
3.3 V on each line. Power the sensor at 3.3 V and strap CSB and SDO
high to select I²C address `0x77`. Connect GP9 to the servo signal.
The example uses a separate 5 V servo supply and a common ground.
Use a servo with a 3.3 V-compatible signal input and verify its pulse
limits before using the endpoints on hardware.
[BMP280 datasheet](https://www.bosch-sensortec.com/media/boschsensortec/downloads/datasheets/bst-bmp280-ds001.pdf) ·
[Editable Brickwright circuit](https://raw.githubusercontent.com/CrispStrobe/brickwright/main/overlay/scratch-gui/static/code-examples/crisplib-pico-bmp-servo-bench.json)

Set `PROGRAM=bmp-servo` before following the appropriate Pico build
commands. The program initializes the I²C bus at startup and prints
`BUS OK` when the expected sensor values and servo calls succeed.
[Pico SDK build](pico-i2c.md#build-with-pico-sdk) ·
[ACK builds](pico-i2c.md#build-with-ack-em-basic-or-ack-pascal)

| Consumer | Source |
| --- | --- |
| ACK EM BASIC | [bmp-servo-ack.bas](../examples/circuit/pico-i2c/bmp-servo-ack.bas) |
| CrispBASIC | [bmp-servo.bas](../examples/circuit/pico-i2c/bmp-servo.bas) |
| CrispLogo | [bmp-servo.lgo](../examples/circuit/pico-i2c/bmp-servo.lgo) |
| Cowgol | [bmp-servo.cow](../examples/circuit/pico-i2c/bmp-servo.cow) |
| ACK Pascal | [bmp-servo.p](../examples/circuit/pico-i2c/bmp-servo.p) |

In Brickwright, open the JSON using **File → Open circuit…** to
inspect or edit the wiring. Use the firmware replay from a Brickwright
checkout to verify the compiled UF2 against the circuit.

```sh
node scripts/verify-crisplib-bmp-servo-firmware.mjs /path/to/firmware.uf2
```

[Measured behavior and image hashes](https://github.com/CrispStrobe/brickwright/blob/main/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#native-pico-bmp280-and-servo-firmware)

## Calling the provider

Pass a service number and four arguments through the usual language
binding. Fill unused arguments with zero.
[Binding syntax for all five languages](pico-i2c.md#calling-the-provider)

| Service | Operation and result | Fixture example |
| --- | --- | --- |
| 32 | Check the BMP280 chip ID, start normal ×1 temperature and pressure measurements, and wait 10 ms. Returns 0 on success. | `32,5,4,119,0` |
| 33 | Read the BMP280 calibration and measurement registers, compensate pressure and temperature, and cache both readings. Returns 0 on success. A failed transfer invalidates the cache. | `33,5,4,119,0` |
| 34 | Return field 0 as centidegrees Celsius plus 4000, or field 1 in decapascals. Returns −1 when no sample is cached. | `34,0,0,0,0` returns 2750 for −12.50 °C. `34,1,0,0,0` returns 9876 for 98,760 Pa. |
| 35 | Send a finite train of 20 ms frames on an output pin. The high phase is 1 or 2 ms and the frame count is 1–1638. The call blocks for the train and leaves the pin driven low. Returns 0 on success or −1 on invalid arguments. | `35,9,1,6,0` sends six 1 ms pulses. `35,9,2,12,0` sends twelve 2 ms pulses. |

The native Pico BMP280 build uses Bosch’s 32-bit fixed-point
compensation. `crisp_bmp280_start` configures the sensor and
`crisp_bmp280_read` updates its caller-owned sample on success. Invalid
arguments or readings return −1, a held I²C line returns −2, and a
NACK returns −3. The host build keeps its original floating-point
path. Rounding can differ between the two compensation formulas.

`crisp_rp2040_servo_pulses` is the C entry point for the finite pulse
train. Start the microsecond timer before calling it and give the
routine exclusive ownership of the GPIO during the train. The
Circuit provider rejects mapped I²C and SPI pins. The example
checks the 1 ms and 2 ms pulse widths, the 20 ms frame spacing, and
the modeled shaft movement.

[BMP280 C interface](../include/crisp/circuit_devices.h) ·
[Pico servo C interface](../include/crisp/rp2040_servo.h) ·
[RP2040 pulse implementation](../c/ports/rp2040/servo.c)
