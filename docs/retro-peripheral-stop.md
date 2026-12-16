# Stop a running peripheral on 65C02 or Z80/CP/M

In Brickwright’s Circuits Editor, open **Examples**, search for the device
and **Stop**, and choose **65C02** or **Z80/CP/M**. Both choices offer ACK EM
BASIC, CrispBASIC, CrispLogo, Cowgol, and ACK Pascal.

Start the simulator and use the scope or logic analyzer to watch repeated
transfers or pulses. Press **Stop** while the device is active. The simulator
releases the VIA or latch outputs. Start again to boot the same image with
fresh device state, including when Stop interrupted an I²C acknowledgement.

| Device API | Activity to watch |
| --- | --- |
| [PCF8574](circuit-api/pcf8574.md) | Writes to the expander and reads an input over I²C. |
| [DS3231](circuit-api/ds3231.md) | Sets and reads the clock over I²C. |
| [MCP3008](circuit-api/mcp3008.md) | Samples voltage divider channels over SPI. |
| [BH1750](circuit-api/bh1750.md) | Starts a conversion and reads the light measurement over I²C. |
| [AS5600](circuit-api/as5600.md) | Reads angle and magnetic magnitude over I²C. |
| [SSD1306](circuit-api/ssd1306.md) | Writes a glyph and the last byte of the OLED framebuffer. |
| [BMP280](circuit-api/bmp280.md) | Reads and compensates pressure and temperature over I²C. |
| [RC servo](circuit-api/servo.md) | Alternates 1 ms and 2 ms pulses. |

| Signal | 65C02 with W65C22 | Z80/CP/M breakout |
| --- | --- | --- |
| SCL and SDA | PB6 and PB7 | Latch Q5 and Q4 control the low-side sinks. Buffer bits 1 and 0 read the bus. |
| SPI clock and MOSI | PB0 and PB1 | Latch Q0 and Q1 |
| MCP3008 MISO and chip select | PB4 and PB3 | Buffer bit 2 and latch Q3 |
| Servo signal | PB0 | Latch Q0 |

The Z80 writes the latch at port `0x40` and reads the buffer at port `0x41`.
On 65C02, ACK EM BASIC and ACK Pascal use the G-Pascal ROM map with the
VIA at `0x7ff0`. CrispBASIC, CrispLogo, and Cowgol use the Eater map
with the VIA at `0x6000`. The gallery selects the map for the language
you choose. These exercises are qualified in simulation.

## Build and replay

Use the [65C02 toolchain](w65c22-i2c-workbenches.md#build-edit-and-replay)
or [Z80 toolchain](z80-spi-sensors.md#build-and-replay). The build repeats
the successful operation in each [named API example](../examples/circuit)
and preserves its fault exit.

```sh
tools/build-w65c22-i2c-examples.sh /tmp/via-stop pcf8574-stop
tools/build-w65c22-gpio-peripherals.sh /tmp/via-servo-stop servo-stop
tools/build-z80-circuit.sh pcf8574-stop /tmp/z80-stop
```

Replace `pcf8574` with the device ID from the table, using `servo` for the
RC servo. Use the GPIO build command for the 65C02 servo and the I²C
build command for the other seven 65C02 devices. The 65C02 output is a
32 KiB ROM per language. The Z80 output is a CP/M `.COM` program per
language.

From Brickwright, replay a shipped example through the wired debugger:

```sh
node scripts/verify-crisplib-native-stop.mjs eater6502 pcf8574 ack-basic
node scripts/verify-crisplib-native-stop.mjs z80 servo ack-pascal
```
