# Stop a running peripheral on Pico or Pico 2

In the Brickwright Circuits Editor, open **Examples**, search for the device
and **Stop**, and choose **Pico** or **Pico 2**. Each card offers ACK EM BASIC,
CrispBASIC, CrispLogo, Cowgol, and ACK Pascal.

Start the simulator and use the scope or logic analyzer to watch repeated
transfers or pulses. Press **Stop** while the device is active. The simulated
MCU releases its pins. Start again to boot from the beginning with fresh
peripheral state, even if Stop interrupted an I²C acknowledgement.
The Circuits Editor also powers down the simulation when you press Stop.

| Device | Activity to watch | Device API |
| --- | --- | --- |
| PCF8574 | Writes to the expander and reads an input | [PCF8574](circuit-api/pcf8574.md) |
| DS3231 | Sets and reads the clock over I²C | [DS3231](circuit-api/ds3231.md) |
| MCP3008 | Reads voltage divider channels over SPI | [MCP3008](circuit-api/mcp3008.md) |
| BH1750 | Starts a conversion and reads the light measurement over I²C | [BH1750](circuit-api/bh1750.md) |
| AS5600 | Reads angle and magnetic magnitude over I²C | [AS5600](circuit-api/as5600.md) |
| SSD1306 | Writes an OLED glyph and updates the last display byte | [SSD1306](circuit-api/ssd1306.md) |
| BMP280 | Reads and compensates pressure and temperature over I²C | [BMP280](circuit-api/bmp280.md) |
| RC servo | Sends alternating 1 ms and 2 ms pulses | [Servo](circuit-api/servo.md) |

Use GP5 for SCL and GP4 for SDA on the I²C fixtures. The MCP3008 uses
GP18 for SCK, GP19 for MOSI, GP16 for MISO, and GP20 for chip select.
The servo signal is GP9. These exercises are qualified in simulation.

## Build and replay

The build starts with the named API calls in
[examples/circuit/pico-i2c](../examples/circuit/pico-i2c). It repeats the
successful operation and preserves the fault exit. See the [Pico SDK and
language toolchains](pico-i2c.md) for setup.

```sh
tools/build-pico-circuit.sh pcf8574-stop /tmp/pico-stop pico
tools/build-pico-circuit.sh pcf8574-stop /tmp/pico2-stop pico2
```

Replace `pcf8574` with the device ID from the table, using `servo` for the
RC servo. Use the UF2 image for the Pico simulator and the ELF image for
the Pico 2 simulator. To generate editable sources without building firmware,
pass the device ID without the `-stop` suffix.

```sh
python3 tools/prepare-peripheral-stop.py examples/circuit/pico-i2c /tmp/pcf8574-source pcf8574
```

From Brickwright, run the wired replay on a shipped image. It checks continued
operation, Stop while a pin is driven, pin release, and another complete
operation on restart.

```sh
node scripts/verify-crisplib-native-stop.mjs pico pcf8574 crispbasic
node scripts/verify-crisplib-native-stop.mjs pico2 pcf8574 ack-pascal
```
