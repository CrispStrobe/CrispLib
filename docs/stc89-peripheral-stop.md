# Stop a running peripheral on STC89C52RC

In Brickwright’s Circuits Editor, open **Examples**, search for the device
and **Stop**, and choose **STC89C52RC**. Each card offers ACK EM BASIC,
CrispBASIC, CrispLogo, Cowgol, and ACK Pascal.

Start the simulator and watch the scope or logic analyzer for repeated
transfers or pulses. Press **Stop** while the device is active. The simulated
MCU releases the driven pins. Start again to boot the same image and see
the device operate again. The new run resets the circuit’s simulated
devices so an interrupted acknowledgement cannot hold the bus.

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

The fixtures use P1.6 for SCL and P1.7 for SDA. For the MCP3008, use
P1.2 for SCK, P1.3 for MOSI, P1.4 for MISO, and P1.6 for chip select.
The servo signal is P1.0. The gallery uses a 22.1184 MHz oscillator.
The [SPI and I²C wiring guide](stc89-spi-peripherals.md) covers the power
rails and level shifters. These exercises are qualified in simulation.

## Build and replay

Set up the [STC89 toolchain](stc89-circuit.md#build). The continuous build
starts from the [device source programs](../examples/circuit/stc89),
repeats the successful operation, and preserves each program’s fault exit.

```sh
tools/build-stc89-circuit.sh /tmp/stc89-stop pcf8574-stop
```

Replace `pcf8574` with the device ID from the table, using `servo` for the
RC servo. The build writes the ACK Pascal Intel HEX image directly under
the output directory. ACK EM BASIC, CrispBASIC, CrispLogo, and Cowgol
use their own subdirectories. To generate editable continuous sources
without building the images, pass the device ID without `-stop`:

```sh
python3 tools/prepare-peripheral-stop.py examples/circuit/stc89 /tmp/pcf8574-source pcf8574
```

From Brickwright, replay a shipped example through the wired debugger:

```sh
node scripts/verify-crisplib-native-stop.mjs stc89c52rc pcf8574 crispbasic
node scripts/verify-crisplib-native-stop.mjs stc89c52rc servo ack-pascal
```
