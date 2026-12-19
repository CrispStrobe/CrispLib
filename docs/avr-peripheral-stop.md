# Stop a running peripheral on Uno and Nano

In the CrispWright Circuits Editor, open **Examples**, search for the device
and **Stop**, and select Uno or classic Nano. The cards offer ACK EM BASIC,
CrispBASIC, CrispLogo, Cowgol, and ACK Pascal.

Start the simulator and use the scope or logic analyzer to watch the signals.
Press **Stop** while the device is active. The simulated AVR stops advancing
and releases its output pins. Start again to run the same image from the
beginning. A fresh run resets the circuit's simulated device state so it
can recover from an interrupted transaction. The firmware in this exercise
is qualified in the simulator.

| Device | Activity to watch | Device API |
| --- | --- | --- |
| PCF8574 | Writes to the expander, reads the input, and lights its LED | [PCF8574](circuit-api/pcf8574.md) |
| DS3231 | Sets and reads the clock over I²C | [DS3231](circuit-api/ds3231.md) |
| MCP3008 | Reads the voltage divider channels over SPI | [MCP3008](circuit-api/mcp3008.md) |
| BH1750 | Starts a conversion and reads the light measurement over I²C | [BH1750](circuit-api/bh1750.md) |
| AS5600 | Reads the angle and magnetic magnitude over I²C | [AS5600](circuit-api/as5600.md) |
| SSD1306 | Writes an OLED glyph and refreshes the last display byte | [SSD1306](circuit-api/ssd1306.md) |
| BMP280 | Reads and compensates pressure and temperature over I²C | [BMP280](circuit-api/bmp280.md) |
| RC servo | Sends alternating 1 ms and 2 ms pulse trains | [Servo](circuit-api/servo.md) |

On these fixtures, I²C uses A5 for SCL and A4 for SDA. The MCP3008 uses
D13 for SCK, D11 for MOSI, D12 for MISO, and D9 for chip select. The servo
uses D9 for its signal. The stopped debugger preserves the OLED framebuffer
until the next run. In the Circuits Editor, Stop also turns off simulation
power.

## Build and replay

The build starts with the existing named API examples in
[examples/circuit/atmega328p](../examples/circuit/atmega328p). The
[preparation script](../tools/prepare-peripheral-stop.py) repeats each
successful device exercise and keeps its fault exit. The two build commands
produce firmware for the same ATmega328P on both boards.

```sh
tools/build-atmega328p-circuit.sh /tmp/avr-stop servo-stop
tools/build-atmega328p-ack-circuit.sh servo-stop /tmp/avr-stop
```

See the [AVR build configuration](native-display-sensor-servo.md) for the
toolchains. To generate editable sources for any device, use the device ID
without the `-stop` suffix.

```sh
python3 tools/prepare-peripheral-stop.py examples/circuit/atmega328p /tmp/servo-source servo
```

From CrispWright, run the wired replay on a shipped image. It checks continued
operation, Stop while a pin is driven, pin release, and another complete
operation on restart.

```sh
node scripts/verify-crisplib-avr-stop.mjs uno servo crispbasic
node scripts/verify-crisplib-avr-stop.mjs nano ds3231 ack-pascal
```
