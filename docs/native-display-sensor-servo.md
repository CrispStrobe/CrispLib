# Native display, BMP280, and servo examples

Open **Circuit → Examples** in Brickwright and choose the chip and language.
The catalog pairs native firmware with the wiring for the selected board.
The examples run in ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, and
ACK Pascal.

| Device API | Circuit card | Result |
| --- | --- | --- |
| [BMP280](circuit-api/bmp280.md) | **CrispLib BMP280 pressure and temperature** | Reads one compensated sample at −12.50 °C and 98,760 Pa. |
| [RC servo](circuit-api/servo.md) | **CrispLib RC servo** | Applies 1 ms and 2 ms pulses in 20 ms frames, then leaves the signal low. |
| [HD44780 20×4](circuit-api/hd44780.md) | **CrispLib HD44780 20×4 text** | Writes text to all four rows, including the final column. |
| [SSD1306](circuit-api/ssd1306.md) | **CrispLib SSD1306 OLED text** | Shows two lines and clips a glyph at the edge of the buffered frame. |
| [SH1106](circuit-api/sh1106.md) | **CrispLib SH1106 OLED text** | Uses the same drawing functions and writes to the panel's visible 128-column window. |

## Qualified native boards

| Board | BMP280 | Servo | HD44780 20×4 | SSD1306 text | SH1106 text |
| --- | --- | --- | --- | --- | --- |
| Arduino Uno R3 | Device card | Device card | Device card | Device card | Device card |
| Classic Arduino Nano | Device card | Device card | Device card | Device card | Device card |
| micro:bit V2 | Device card | Device card | Device card | Device card | Device card |
| Raspberry Pi Pico (RP2040) | Device card | Device card | Device card | Device card | Device card |
| STM32F030F4 | Device card | Device card | Device card | Device card | Device card |
| STM32G030C6 | Device card | Device card | Device card | Device card | Device card |

Choose **CrispLib BMP280 pressure and temperature** or **CrispLib RC
servo** to run a standalone sensor or servo. The
[Pico combined bench](pico-bmp-servo.md) and
[STM32 GPIO and motor timing bench](stm32f030-gpio-motor.md) are also
available for programs that use several peripherals.

## Wiring and device settings

| Board | I²C SCL | I²C SDA | Servo signal |
| --- | --- | --- | --- |
| Uno R3 and classic Nano | A5 (19) | A4 (18) | D9 |
| micro:bit V2 | P0 (0) | P1 (1) | P8 on the dedicated servo fixture |
| Pico | GP5 (5) | GP4 (4) | GP9 |
| STM32F030 and STM32G030 | PA0 (0) | PA1 (1) | PA3 (3) |

The BMP280, SSD1306 and SH1106 circuits put 3.3 V on the device side.
The AVR fixtures use a bidirectional translator between their 5 V
controller and the 3.3 V parts. The LCD fixtures use a 5 V PCF8574
backpack at address 0x27. The 3.3 V boards use a level translator for
the backpack. The servo motor supply is 5 V in the dedicated fixtures. The MCU and servo
supply share ground. A 10 kΩ resistor holds the signal low while the MCU
pin is floating.

The BMP280 ties CSB and SDO high for the 0x77 I²C address. OLEDs use
0x3C. The SH1106 fixture starts each page at column 2. The glyph and
text functions draw into a RAM buffer. `OledShow` transfers that buffer
to the display. On AVR the font resides in flash, leaving RAM for
the framebuffer and the application stack.

## Source, builds, and replays

- [AVR programs](../examples/circuit/atmega328p) and [AVR toolchains](atmega328p-spi-sensors.md)
- [Shared ARM programs](../examples/circuit/stm32f030) and [STM32 toolchains](stm32f030-spi-sensors.md)
- [micro:bit toolchains](microbit-v2-spi-sensors.md) and [Pico display, BMP280, and servo programs](../examples/circuit/pico-i2c)

Use `bmp280`, `servo`, `lcd20`, `oled-text`, or `sh1106-text` as the
build scenario. For example, build BMP280 firmware with the board toolchains.

```sh
tools/build-atmega328p-circuit.sh /tmp/avr-bmp280 bmp280
tools/build-atmega328p-ack-circuit.sh bmp280 /tmp/avr-bmp280
tools/build-microbit-v2-circuit.sh /tmp/microbit-bmp280 bmp280
tools/build-stm32f030-circuit.sh bmp280 /tmp/stm32-bmp280 stm32g030
tools/build-pico-circuit.sh bmp280 /tmp/pico-bmp280
```

Build a Pico OLED program with `tools/build-pico-circuit.sh oled-text /tmp/pico-oled`
or choose `sh1106-text`. Use the `servo` scenario to build the standalone
servo firmware. The two AVR boards share the compiled image, and
each has its own circuit fixture. In AVR ACK firmware the BMP280 reads
the sensor through the ACK-linked provider and calls a bounded AVR GCC
flash routine for the shared 32-bit compensation.

In the Code editor, **Export CrispLib firmware project…** packages the
board toolchain inputs for an editable CrispBASIC program. Run the
archive's build script and select its result with **Load rebuilt CrispLib
firmware…** on the matching circuit. All 23 board and device
export profiles were rebuilt from edited source and replayed the edited
program on the matching wired simulator.

The Brickwright CLI covers all 150 board, peripheral, and language
combinations in the table with 540 wired simulator cases. It checks display text or framebuffer
bytes, sensor bus traffic, and measured servo pulses on two cold boots
per route. Fault cases cover address and page-data NACK, a wrong
BMP280 chip ID, an AVR timer stall, and a disconnected micro:bit, Pico, or STM32
servo signal. Physical-hardware testing remains pending.

```sh
# Replay the gallery's released images on all six board profiles.
node scripts/verify-crisplib-display-sensor-servo-matrix.mjs

# Replay a local build on one wired fixture.
node scripts/verify-crisplib-display-sensor-servo.mjs nano bmp280 /tmp/avr-bmp280/ack-basic.hex
```
