# I²C sensors on the Uno R3 and classic Nano

In Brickwright, open **Circuit → Examples** and search for **CrispLib AVR I²C sensor snapshots**. Choose a language and select **Arduino Uno** or **Arduino Nano** in the chip picker. Switch to **Sim**, reveal the right pane if it is hidden, and select **Controller**. When all five readings match the test circuit, the serial console shows `SENSOR OK`. [Brickwright PR #2703](https://github.com/CrispStrobe/brickwright/pull/2703)

For an editable single-sensor program, open **Code → Examples** and search for the part number, such as **CrispLib TCS34725 color sensor**.

The five images target the 16 MHz ATmega328P. They use A5 for SCL and A4 for SDA, which are pins 19 and 18 in CrispLib. Both lines have 4.7 kΩ pull-ups to the simulated 3.3 V sensor rail. The controller runs at 5 V and shares the sensor ground. The provider reserves Timer 1 for bus timing, and the fixture reports at 9600 baud on UART0.

| Device API | Fixture address | Reading checked |
| --- | --- | --- |
| [TCS34725 color sensor](circuit-api/tcs34725.md) | `0x29` | 50,000 clear counts. The same burst reads red, green, and blue. |
| [INA219 shunt and bus monitor](circuit-api/ina219.md) | `0x40` | Signed shunt code −1250 and bus voltage register `0x2582`. |
| [MPU6050 motion sensor](circuit-api/mpu6050.md) | `0x68` | Y acceleration −0.5 g and X gyro −20 °/s. The same burst reads the other axes and temperature. |
| [VEML7700 ambient light sensor](circuit-api/veml7700.md) | `0x10` | Ambient light code 40,000 and white light code 25,600. |
| [SGP30 raw gas signals](circuit-api/sgp30.md) | `0x58` | Raw hydrogen code 38 and ethanol code 26 after both CRC checks. |

## Read a sample from your program

Call the device's `Begin` once if it has one. Then call `Sample`, check its status, and use the named getters before sampling another device. For the SGP30 raw reading, call `Sample` directly. One cache belongs to the provider. A failed initialization or read clears it. Each getter returns one octet so that a full unsigned reading can also be used from languages with 16-bit signed integers. The device pages show the argument order and how to interpret the returned bytes.

- [ACK EM BASIC](../examples/circuit/atmega328p/sensor-snapshots-ack.bas)
- [CrispBASIC](../examples/circuit/atmega328p/sensor-snapshots.bas)
- [CrispLogo](../examples/circuit/atmega328p/sensor-snapshots.lgo)
- [Cowgol](../examples/circuit/atmega328p/sensor-snapshots.cow)
- [ACK Pascal](../examples/circuit/atmega328p/sensor-snapshots.p)

## Build and replay

Use the [AVR tool setup](atmega328p-spi-sensors.md#build-and-replay) and the [pinned ACK fixture runtime](https://github.com/CrispStrobe/ack/tree/133377403/plat/atmega328p).

```sh
tools/build-atmega328p-circuit.sh /tmp/crisplib-avr-snapshots sensor-snapshots
ACK_AVR_OBJ=/path/to/ack/.obj ACK_AVR_SOURCE=/path/to/ack \
  tools/build-atmega328p-ack-circuit.sh sensor-snapshots /tmp/crisplib-avr-snapshots
```

From the Brickwright checkout, run the same HEX image on each board.

```sh
for board in uno nano; do
  for language in ack-basic crispbasic logo cowgol ack-pascal; do
    node scripts/verify-crisplib-sensor-snapshots.mjs \
      "$board" "/tmp/crisplib-avr-snapshots/$language.hex"
  done
done
```

The replay checks two cold boots, the wire data for all five sensors, per-device acquisition delays, the VEML7700 clock rate, bus release, and cache invalidation after NACK. Four simulator fault cases cover a wrong chip ID, an early color read, and a bad CRC in each gas word. Physical boards and bootloader uploads remain unqualified.

## Qualification results

All 20 cold boots produced 31 bus frames and ten repeated STARTs.
The VEML7700 clock period stayed between 51.38 and 79.57 µs. The
SGP30 read began 25.09–25.16 ms after the acquisition command.
Both boards and all five languages passed each of the four injected faults.

The three AVR GCC images use the shared timer-paced I²C driver. The
pinned ACK compiler's GPIO callbacks provide the edge spacing in the
two ACK images. Timer 1 still measures device waits and bus timeouts.
The final electrical and Chromium replays used bw-board `9b1c1a10`
and bw-circuit-ui `ced511b`. [Brickwright replay results and firmware hashes](https://github.com/CrispStrobe/brickwright/blob/fc1c990ea03e411a65b8140a31aebd51958a1429/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#native-atmega328p-i%C2%B2c-sensor-snapshots)

| Consumer | Flash | Static SRAM |
| --- | ---: | ---: |
| ACK EM BASIC | 26,760 B | 172 B |
| CrispBASIC | 7,766 B | 138 B |
| CrispLogo | 30,438 B | 1,576 B |
| Cowgol | 8,242 B | 1,246 B |
| ACK Pascal | 21,494 B | 110 B |
