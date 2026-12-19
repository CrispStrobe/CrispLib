# Native display, BMP280, and servo examples

Open **Circuit → Examples** in CrispWright and choose the chip and language.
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
| Raspberry Pi Pico 2 (RP2350) | Device card | Device card | Device card | Device card | Device card |
| STM32F030F4 | Device card | Device card | Device card | Device card | Device card |
| STM32G030C6 | Device card | Device card | Device card | Device card | Device card |
| Z80/CP/M | — | — | Device card | Device card | Device card |
| 6502 Breadboard | — | — | Device card | Device card | Device card |
| STC89C52RC | Device card | Device card | Device card | Page-aligned text | Page-aligned text |

Choose **CrispLib BMP280 pressure and temperature** or **CrispLib RC
servo** to run a standalone sensor or servo. The
[Pico combined bench](pico-bmp-servo.md) and
[STM32 GPIO and motor timing bench](stm32f030-gpio-motor.md) are also
available for programs that use several peripherals.

The **HD44780 20×4 text** card also offers **Z80/CP/M** and
**6502 Breadboard** in all five languages. Both fixtures write
`CRISPLIB`, `READY`, `ROW-THREE`, and `EDGE!` to the four rows,
with the final character in column 20.

## HD44780 on Z80 and 65C02

| Chip choice | Wiring | Firmware and console |
| --- | --- | --- |
| Z80/CP/M | The output latch at `0x40` drives the open-drain sinks. The input buffer at `0x41` reads SCL and SDA. | CP/M `.COM` program at `0x0100`, with 64 KiB of RAM and the BDOS console |
| 6502 Breadboard | W65C22 PB6 is SCL and PB7 is SDA. | CrispBASIC, CrispLogo and Cowgol use Eater VIA `$6000` and ACIA `$5000`. ACK EM BASIC and ACK Pascal use G-Pascal VIA `$7FF0` and its PA1 console. |

Both boards use logical pins 14 and 15 and the PCF8574 backpack at
`0x27`. The [HD44780 API page](circuit-api/hd44780.md) documents the
named calls and their arguments. The
[five shared source files](../examples/circuit/via-i2c) use the same
display geometry, text, and cursor positions on both boards.

Use the [Z80 toolchain](z80-i2c-peripherals.md#build-the-five-cpm-programs) or the
[65C02 toolchain](w65c22-i2c.md#build-and-replay) to rebuild the examples.

```sh
tools/build-z80-circuit.sh lcd20 /tmp/z80-lcd20
tools/build-w65c22-i2c-examples.sh /tmp/via-lcd20 lcd20
```

From CrispWright, pass `z80 via lcd20` to the matrix command below to
check both LCD fixtures. The 50 simulator cases check all four rows, an
address NACK, and release of each bus line after a held-line fault.

## SSD1306 and SH1106 on Z80 and 65C02

Open **CrispLib SSD1306 OLED text** or **CrispLib SH1106 OLED text** and
select **Z80/CP/M** or **6502 Breadboard**. Both use the same firmware
maps and SCL/SDA pin numbers as the 20×4 LCD. The OLED variants use
3.3 V pull-ups and device power at address 0x3C. The Z80 latch and buffer
keep their separate 5 V supply. The simulator checks the actual OLED
supply in both fixtures.

Both drivers keep a 1,024-byte framebuffer. Draw text or glyphs with
the [SSD1306](circuit-api/ssd1306.md) or [SH1106](circuit-api/sh1106.md)
functions, then call `OledShow` to send all eight pages. SH1106 starts
each visible page at column 2. Cowgol can call
`ClOledText(x, y, ink, text)` with a zero-terminated string after
including `peripherals.coh`. ACK BASIC uses `clboledtext` with a BASIC
string, and the ACK Pascal examples pass a packed array and its length.

During the SH1106 replay, the Z80 CrispLogo program had about 3.5 KiB
left in its 4 KiB reserved stack. On the 65C02, the gap between the end
of BSS and the lowest sampled software stack pointer was about 13 KiB
for Eater Cowgol and 10 KiB for G-Pascal ACK Pascal. These figures apply
to the supplied examples. Allow several seconds for a full redraw in
the 1 MHz G-Pascal configuration.

Use the same toolchains as the LCD. The
[example sources in all five languages](../examples/circuit/via-i2c)
are shared by both boards.

```sh
tools/build-z80-circuit.sh oled-text /tmp/z80-oled
tools/build-w65c22-i2c-examples.sh /tmp/via-sh1106 sh1106-text
```

Pass `z80 via oled-text sh1106-text` to the CrispWright matrix to run
the 20 firmware choices. It checks every page byte, the SH1106 offset,
clipping at the final column, address and data NACK, and release after
a held clock or data line.

## HD44780, SSD1306 and SH1106 on STC89C52RC

In CrispWright, open **Circuit → Examples** and choose **STC89C52RC**
on the display card. Each circuit has a schematic and firmware for ACK EM
BASIC, CrispBASIC, CrispLogo, Cowgol, and ACK Pascal.

| Display | Supply and address | Text operations |
| --- | --- | --- |
| HD44780 20×4 with PCF8574 | 5 V, address 0x27 | Begin in 20×4 mode, clear, move to a zero-based column and row, then write text. |
| SSD1306 | 3.3 V through an I²C level shifter, address 0x3C | Begin, clear with a fill value of 0, and write text on an eight-pixel page boundary. |
| SH1106 | 3.3 V through an I²C level shifter, address 0x3C | Same text operations as SSD1306, with a two-column RAM offset. |

All three circuits use P1.6 for SCL and P1.7 for SDA, with external pull-ups.
Use `OledText` or `OledGlyph` with ink 1 and a y coordinate of
0, 8, 16, 24, 32, 40, 48, or 56. Glyphs occupy eight columns and clip
at column 127. Writes appear immediately. This provider supports a full
clear and opaque ASCII text. The 1,024-byte framebuffer, arbitrary pixel
drawing, and `OledShow` belong to boards with more RAM.

On this board, ACK EM BASIC writes whole strings with
`CALL clblcdcapture(STATUS%)` or
`CALL clboledcapture(X%,Y%,LIGHT%,STATUS%)`, followed by `PRINT "text"`.
Call `clblcdrestore(STATUS%)` or `clboledrestore(STATUS%)` to send the
captured bytes and resume terminal output. Check the returned status
after each call. Capture holds up to 16 characters, excluding the line
ending. Additional characters are discarded. CrispLogo uses `cllcdcapture` and
`cllcdrestore`, or `cloledcapture x y ink` and `cloledrestore`.
The [OLED Logo binding](../bindings/circuit/oled-console.lgo) supplies the
latter pair. CrispBASIC,
Cowgol, and ACK Pascal pass strings directly to the display functions.

| Display | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| HD44780 20×4 | [Source](../examples/circuit/stc89/lcd20-ack.bas) | [Source](../examples/circuit/stc89/lcd20.bas) | [Source](../examples/circuit/stc89/lcd20.lgo) | [Source](../examples/circuit/stc89/lcd20.cow) | [Source](../examples/circuit/stc89/lcd20.p) |
| SSD1306 | [Source](../examples/circuit/stc89/oled-text-ack.bas) | [Source](../examples/circuit/stc89/oled-text.bas) | [Source](../examples/circuit/stc89/oled-text.lgo) | [Source](../examples/circuit/stc89/oled-text.cow) | [Source](../examples/circuit/stc89/oled-text.p) |
| SH1106 | [Source](../examples/circuit/stc89/sh1106-text-ack.bas) | [Source](../examples/circuit/stc89/sh1106-text.bas) | [Source](../examples/circuit/stc89/sh1106-text.lgo) | [Source](../examples/circuit/stc89/sh1106-text.cow) | [Source](../examples/circuit/stc89/sh1106-text.p) |

Pass `lcd20`, `oled-text`, or `sh1106-text` as the second argument to
`tools/build-stc89-circuit.sh /tmp/stc89-display DEVICE`. From a CrispWright
checkout, run `node scripts/verify-crisplib-display-sensor-servo-matrix.mjs stc89 lcd20 oled-text sh1106-text`
to replay those device cards. Code can export an editable CrispBASIC
project for each display. Follow the ZIP's build instructions, then
load the resulting Intel HEX onto the same circuit.


## BMP280 and RC servo on STC89C52RC

Choose **STC89C52RC** on the BMP280 or RC servo card in **Circuit → Examples**.
The firmware runs with the board's 22.1184 MHz oscillator in 12T mode.

- **BMP280** uses P1.6 for SCL and P1.7 for SDA, pulled up through a
  level shifter to the 3.3 V sensor. Tie CSB high for I²C. SDO high
  selects 0x77, and SDO low selects 0x76. Call
  `Bmp280Begin(scl, sda, address)`, then `Bmp280Sample(scl, sda, address)`.
  `Bmp280TemperatureCode()` returns centidegrees Celsius plus 4,000.
  `Bmp280Pressure()` returns decapascals. The example verifies
  `2750` (−12.50 °C) and `9876` (98,760 Pa), then checks that a
  NACK invalidates both cached readings. See the [BMP280 API](circuit-api/bmp280.md)
  and the [Bosch BMP280 datasheet](https://www.bosch-sensortec.com/media/boschsensortec/downloads/datasheets/bst-bmp280-ds001.pdf).
- **RC servo** uses P1.0, with a 5 V servo supply and common ground.
  `ServoPulse(0, pulseMs, frames)` sends one or two milliseconds of high
  time per 20 ms frame. Pass 1–1,000 frames. It returns after the burst
  and leaves P1.0 low. The driver owns Timer 0, and Timer 1 continues to
  serve the UART. P1.0 starts released high at reset, then the driver
  establishes a low interval before its first timed pulse. See the
  [servo API](circuit-api/servo.md) and the [STC89 timer manual](https://www.stcmicro.com/datasheet/STC89C51RC-en.pdf#page=89).

| Part | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| BMP280 | [Source](../examples/circuit/stc89/bmp280-ack.bas) | [Source](../examples/circuit/stc89/bmp280.bas) | [Source](../examples/circuit/stc89/bmp280.lgo) | [Source](../examples/circuit/stc89/bmp280.cow) | [Source](../examples/circuit/stc89/bmp280.p) |
| RC servo | [Source](../examples/circuit/stc89/servo-ack.bas) | [Source](../examples/circuit/stc89/servo.bas) | [Source](../examples/circuit/stc89/servo.lgo) | [Source](../examples/circuit/stc89/servo.cow) | [Source](../examples/circuit/stc89/servo.p) |

Build either scenario with `tools/build-stc89-circuit.sh /tmp/stc89 DEVICE`,
where `DEVICE` is `bmp280` or `servo`. To rebuild a CrispBASIC edit,
export its STC89 firmware ZIP from Code, run the included build script
and import the result onto the original circuit. Replay the two cards
from a CrispWright checkout with

```sh
node scripts/verify-crisplib-display-sensor-servo-matrix.mjs stc89 bmp280 servo
```


## Pico 2 (RP2350)

Choose **Pico 2** in **Circuit → Examples** on the BMP280, RC servo,
HD44780 20×4, SSD1306 text, or SH1106 text card. The chip picker offers
ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, and ACK Pascal for this board.

Both Pico boards use GP5 for SCL and GP4 for SDA on these examples.
The servo uses GP9. The 20×4 backpack runs from 5 V through a level
shifter. The BMP280 and OLED circuits use 3.3 V. Pico 2 firmware uses the
RP2350 SIO, pads, and microsecond timer from the Raspberry Pi SDK.
[Official Pico 2 board pinout](https://pip-assets.raspberrypi.com/categories/1005-raspberry-pi-pico-2/documents/RP-008299-DS-2-pico-2-datasheet.pdf)

The source programs live in [examples/circuit/pico-i2c](../examples/circuit/pico-i2c).
Use Raspberry Pi Pico SDK 2.2.0 with the ARM toolchain, CMake, Ninja, and
picotool. Set `CRISPBASIC`, `LOGOC`, `COWGOL_SOURCE`, and
`PICO_SDK_PATH` as for Pico. Set `ACK` to the installed ACK compiler
with the `rp2040` target and `ACKDIR` to its install prefix. The Pico 2
build reuses ACK's Thumb backend and language runtimes. The Pico SDK initializes
RP2350 clocks and UART before entering the linked ACK program.

```sh
tools/build-pico-circuit.sh bmp280 /tmp/pico2-bmp280 pico2
```

To build only the two ACK languages, set `CRISPLIB_ACK_ONLY=1`.
Use the [qualified ACK compiler](circuit-platforms.md#build-native-ack-em-basic-and-ack-pascal-examples-for-pico).
The Pico SDK builds the RP2350 startup and picotool writes the UF2s.

```sh
CRISPLIB_ACK_ONLY=1 ACKDIR=/path/to/ack \
  ACK=/path/to/ack/bin/ack PICO_SDK_PATH=/path/to/pico-sdk \
  sh tools/build-pico-circuit.sh bmp280 /tmp/pico2-bmp280 pico2
```

The output directory contains `ack-basic.elf`, `pascal.elf` and
their companion UF2s. CrispWright uses the ELFs in LabWired. The
UF2s are for flash loading. All 94 ACK routes passed in the wired
simulator. Physical testing is pending.
[Pico 2 ACK build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/f744ac403fa35d286dc6a55ea84d7eeaed12d154/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-pico-2-rp2350)

To change a CrispBASIC example, open its Pico 2 version in **Code**, edit
the source, and choose **Export CrispLib firmware project…** with the Pico 2
profile. Unzip the project and run `sh build.sh` with the tools listed in
its README. Return to the same Code Editor project, choose **Load rebuilt
CrispLib firmware…**, and select `build/crispbasic-result.json`. CrispWright
checks the board, source, and wiring before loading the ELF and starts
the simulation paused. The command-line equivalent sets
`CRISPBASIC_PROGRAM` to the edited program path when calling the builder.

From the CrispWright checkout, replay all Pico 2 versions and their fault
cases with

```sh
node scripts/verify-crisplib-display-sensor-servo-matrix.mjs pico2
```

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
firmware…** on the matching circuit. All 27 board and device
export profiles were rebuilt from edited source and replayed the edited
program on the matching wired simulator.

The CrispWright CLI covers all 150 board, peripheral, and language
combinations of the six boards that offer all five devices with 540 wired simulator cases. It checks display text or framebuffer
bytes, sensor bus traffic, and measured servo pulses on two cold boots
per route. Fault cases cover address and page-data NACK, a wrong
BMP280 chip ID, an AVR timer stall, and a disconnected micro:bit, Pico, or STM32
servo signal. Physical-hardware testing remains pending.

```sh
# Replay the gallery's released images, including the retro LCD builds.
node scripts/verify-crisplib-display-sensor-servo-matrix.mjs

# Replay a local build on one wired fixture.
node scripts/verify-crisplib-display-sensor-servo.mjs nano bmp280 /tmp/avr-bmp280/ack-basic.hex
```
