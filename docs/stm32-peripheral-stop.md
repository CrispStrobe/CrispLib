# Stop a running peripheral on STM32F030 or STM32G030

In CrispWright’s Circuits Editor, open **Examples**, search for the device
and **Stop**, and choose **STM32F030** or **STM32G030**. Each card offers
ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, and ACK Pascal.

Start the simulator and watch the repeated device activity on the scope or
logic analyzer. Press **Stop** during a transfer or a pulse. The simulated
MCU releases the driven pins. Start again to boot the same image and see
another transfer or pulse. The fresh run resets the simulated device state
so a slave can recover from an interrupted acknowledgement.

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

The two STM32 fixtures use PA0 for SCL and PA1 for SDA. For the MCP3008,
use PA2 for SCK, PA3 for MOSI, PA4 for MISO, and PA6 for chip select.
The servo signal is PA3. These exercises are qualified in simulation.

## Build and replay

The build starts with the named APIs in
[examples/circuit/stm32f030](../examples/circuit/stm32f030) and repeats the
successful operation. The fault exit stays in the program. Follow the
[STM32 toolchain setup](stm32f030-spi-sensors.md#build-and-verify) to build
the five binary images for either simulator profile.

```sh
tools/build-stm32f030-circuit.sh pcf8574-stop /tmp/f030-stop stm32f030
tools/build-stm32f030-circuit.sh pcf8574-stop /tmp/g030-stop stm32g030
```

Replace `pcf8574` with the device ID from the table, using `servo` for the
RC servo. To generate editable sources without building the firmware:

```sh
python3 tools/prepare-peripheral-stop.py examples/circuit/stm32f030 /tmp/pcf8574-source pcf8574
```

From CrispWright, replay a shipped example through the wired debugger:

```sh
node scripts/verify-crisplib-native-stop.mjs stm32f030 pcf8574 crispbasic
node scripts/verify-crisplib-native-stop.mjs stm32g030 servo ack-pascal
```
