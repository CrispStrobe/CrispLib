# Stop a running peripheral on micro:bit V2

In CrispWright’s Circuits Editor, open **Examples**, search for the device
and **Stop**, and choose **micro:bit V2**. Each card offers ACK EM BASIC,
CrispBASIC, CrispLogo, Cowgol, and ACK Pascal.

Start the simulator and watch the scope or logic analyzer for repeated
transfers or pulses. Press **Stop** while the device is active. The simulated
MCU releases the driven pins. Start again to boot the same image and see
the device run again. A fresh run resets simulated device state so an
interrupted acknowledgement cannot leave the new run with a held bus.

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

The breakout uses P0 for SCL and P1 for SDA. For the MCP3008, use
P13 for SCK, P15 for MOSI, P14 for MISO, and P16 for chip select.
The servo signal is P8. These exercises are qualified in simulation.

## Build and replay

Set up the [micro:bit toolchain](microbit-v2-spi-sensors.md#build-and-replay).
The build repeats the successful operation and preserves the fault exit.
It uses the named API calls in
[examples/circuit/microbit-v2](../examples/circuit/microbit-v2), with
the BMP280 source shared with STM32 and a servo source adapted to P8.

```sh
tools/build-microbit-v2-circuit.sh /tmp/microbit-stop pcf8574-stop
```

Replace `pcf8574` with the device ID from the table, using `servo` for the
RC servo. The build writes the continuous source under `continuous-source/`
and the HEX image under each language’s output directory. CrispWright
boots the HEX image on its LabWired nRF52833 model.

From CrispWright, replay a shipped example through the wired debugger:

```sh
node scripts/verify-crisplib-native-stop.mjs microbit pcf8574 crispbasic
node scripts/verify-crisplib-native-stop.mjs microbit servo ack-pascal
```
