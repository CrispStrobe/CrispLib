# SPI and I²C peripherals on the Uno R3 and classic Nano

Native 16 MHz ATmega328P firmware runs on the Brickwright Uno R3 and
classic Nano circuits in ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, and
ACK Pascal. It drives MAX7219 and MCP3008 over SPI and accesses BH1750,
AS5600, and SSD1306 over I²C. Each language uses the same HEX image on
both simulated boards. The editable Uno **Run in Circuit** examples
also support all five languages through the host runtime.
The [native gallery cards](https://github.com/CrispStrobe/brickwright/pull/2695)
are searchable as **CrispLib AVR SPI and I²C peripherals** and offer both
boards in the Chip picker.

## Wire the circuit

| Board pins | Fixture connection |
| --- | --- |
| D13 clock and D11 data out | MAX7219 CLK and DIN plus MCP3008 CLK and DIN |
| D10 | MAX7219 LOAD with a 10 kΩ pull-up to 5 V |
| D9 | MCP3008 CS with a 10 kΩ pull-up to 5 V |
| D12 | MCP3008 DOUT. Leave MAX7219 DOUT open. |
| A5 SCL and A4 SDA | BH1750, AS5600, and SSD1306. Add a 4.7 kΩ pull-up to 3.3 V per line. |
| Power | Board, matrix and MCP3008 VDD and VREF at 5 V. I²C devices at 3.3 V. All grounds are common. |

Use the 3.3 V pull-ups shown in the fixture. The AVR keeps both
I²C output latches low and releases the lines through the direction
register. The ATmega328P accepts these levels as highs at a 5 V
supply. The BH1750 ADDR strap is high (`0x5c`), AS5600 uses `0x36`,
and SSD1306 uses `0x3c` with 128×64 page addressing.
[Editable circuit](https://raw.githubusercontent.com/CrispStrobe/brickwright/main/overlay/scratch-gui/static/code-examples/crisplib-atmega328p-spi-sensors-bench.json) ·
[ATmega328P datasheet](https://ww1.microchip.com/downloads/en/DeviceDoc/ATmega48A-PA-88A-PA-168A-PA-328-P-DS-DS40002061A.pdf) ·
[Uno R3 pinout](https://content.arduino.cc/assets/A000066-full-pinout.pdf) ·
[Classic Nano pinout and specifications](https://store.arduino.cc/arduino-nano)

## Use the bindings

The startup wrapper configures UART0 at 9600 baud, Timer 1 for
microsecond timing, and the two buses. The compact examples use
the same service numbers as the VIA examples with the pin arguments
below. Call the SPI bind service before selecting a peripheral.

| Service | Example operands after the service number |
| --- | --- |
| 4 · Wait | `100,0,0,0` waits 100 ms. |
| 22 · SPI bind | `13,11,10,127` selects MAX7219. `13,11,9,12` selects MCP3008. |
| 23 · Matrix init | `7,0,0,0` sets intensity 7 and clears all rows. |
| 24 · Matrix write | `1,129,0,0` sets the outside pixels of the first row. |
| 25 · ADC read | `0,1,0,0` reads channel 0 single-ended and returns 512 in the fixture. |
| 26 · Light start | `19,18,92,0` starts high-resolution mode and waits 180 ms. |
| 27 · Light read | `19,18,92,0` reads and caches whole lux. |
| 28 · Light byte | `0,0,0,0` reads the low byte. `1,0,0,0` reads the high byte. |
| 29 · Angle read | `19,18,0,0` returns the raw angle as 3072 for 270°. |
| 30 · OLED init | `19,18,60,0` initializes the display in page mode. |
| 31 · OLED pixel byte | `2450,60,1023,165` writes page 7, column 127. The bus argument is `19*128+18`. |

See the shared service reference for other operands, register values,
and return codes. Keep Timer 1 and the assigned GPIO pins available
to the adapter. The examples use foreground calls with interrupts
disabled by the standalone startup environment.
[Service reference](w65c22-spi-sensors.md#use-the-five-language-bindings) ·
[ATmega328P adapter](../c/ports/atmega328p/spi-sensor-circuit.c)

| Language | ADC call after SPI bind | Source |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbadcreadsingle(CHANNEL%, RESULT%)` | [spi-sensors-ack.bas](../examples/circuit/atmega328p/spi-sensors-ack.bas) |
| CrispBASIC | `FNclcircuit(25,0,1,0,0)` | [spi-sensors.bas](../examples/circuit/atmega328p/spi-sensors.bas) |
| CrispLogo | `(clcircuit 25 0 1 0 0)` | [spi-sensors.lgo](../examples/circuit/atmega328p/spi-sensors.lgo) |
| Cowgol | `ClCircuit(25,0,1,0,0)` | [spi-sensors.cow](../examples/circuit/atmega328p/spi-sensors.cow) |
| ACK Pascal | `ClAdcReadSingle(0)` | [spi-sensors.p](../examples/circuit/atmega328p/spi-sensors.p) |

## Build and replay

Set `CRISPBASIC`, `LOGOC`, and `COWGOL_SOURCE` to the tool paths
described in the VIA build guide. Install AVR GCC and avr-libc.
The tested AVR GCC version was 9.5.0. Override `AVR_CC` and
`AVR_OBJCOPY` if needed. The build emits Intel HEX and ELF files.
[Language tool setup](w65c22-i2c.md#build-and-replay) ·
[Firmware build script](../tools/build-atmega328p-spi-sensors.sh)

```sh
tools/build-atmega328p-spi-sensors.sh /tmp/crisplib-avr-roms
```

For ACK EM BASIC and ACK Pascal, build the EM22 tools and AVR assembler
and code generator from the [qualified ACK revision](https://github.com/CrispStrobe/ack/tree/133377403/plat/atmega328p).
Use the same checkout for the startup source. The build reuses ACK's
fixture runtime and the native CrispLib provider.

```sh
ACK_AVR_OBJ=/path/to/ack/.obj ACK_AVR_SOURCE=/path/to/ack \
  tools/build-atmega328p-ack-spi-sensors.sh /tmp/crisplib-avr-roms
```

In the Brickwright checkout, replay each image on both board profiles.

```sh
for board in uno nano; do
  for language in ack-basic crispbasic logo cowgol ack-pascal; do
    node scripts/verify-crisplib-spi-sensors-firmware.mjs "/tmp/crisplib-avr-roms/$language.hex" "$board"
  done
done
```

[Brickwright replay evidence and HEX hashes](https://github.com/CrispStrobe/brickwright/blob/main/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#native-atmega328p-spi-and-i%C2%B2c-peripherals)

## ACK AVR qualification status

The AVR [compiler and startup revision](https://github.com/CrispStrobe/ack/commit/133377403)
passed both cold boots and the disconnected-MISO check for both ACK
languages on Uno R3 and classic Nano. The simulator measured 24 matrix
frames, seven ADC frames, and 60 I²C frames in each clean boot. It checked
the MAX7219 rows, MCP3008 values, BH1750 conversion interval, AS5600
registers, SSD1306 pixels, I²C NACK cleanup, and a 367.5 µs maximum
ADC conversion interval in both ACK images.

| Consumer | Flash | Static SRAM including alignment |
| --- | ---: | ---: |
| ACK EM BASIC | 31,270 B | 192 B |
| ACK Pascal | 22,834 B | 176 B |

The named fixtures use the dedicated AVR startup and console runtime.
General ACK AVR target registration and physical-board qualification are
separate roadmap items.
