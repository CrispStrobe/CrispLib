# Individual SPI and I²C devices on Uno R3 and classic Nano

In a build from the [Brickwright qualification branch](https://github.com/CrispStrobe/brickwright/tree/feat/crisplib-pico2-dedicated-i2c),
open **Circuit → Examples** and search for the part number. Choose **Arduino Uno**
or **Arduino Nano**, then select a language. Start the simulator and open the
serial console. Success prints `BUS OK`, or `BUS-OK` in CrispLogo.

| Device API | Bus | What the example does |
| --- | --- | --- |
| [MAX7219](circuit-api/max7219.md) | 5 V SPI | Write all eight rows of an X and check the intensity setting. Disconnect LOAD to check that the display stays in shutdown. |
| [MCP3008](circuit-api/mcp3008.md) | 5 V SPI | Read CH0 and CH3 in single-ended mode and CH0 minus CH1 in differential mode. Check returned codes, conversion time, and disconnected MISO. |
| [BH1750](circuit-api/bh1750.md) | I²C 0x5C | Wait for the high-resolution measurement and read both bytes of 40,000 lux. |
| [AS5600](circuit-api/as5600.md) | I²C 0x36 | Read raw angle, filtered angle, and magnet magnitude. The fixture’s 270° angle is 3072 counts. |
| [SSD1306](circuit-api/ssd1306.md) | I²C 0x3C | Draw a glyph in page zero and set the last byte in page seven. Check that page eight is rejected. |

## Wiring

The same 16 MHz ATmega328P HEX image runs on both boards. The numbers in the
library calls match the Arduino digital pin numbering.

- Both SPI examples use D13 for SCK and D11 for MOSI. MAX7219 LOAD uses D10.
  The matrix and controller share the 5 V rail.
- MCP3008 uses D9 for CS and D12 for MISO. The 5 V rail feeds VDD, VREF, and
  the two input dividers. The expected conversions are 512, 767, and 512.
- BH1750, AS5600, and SSD1306 use A5 for SCL and A4 for SDA. Pass 19 and 18
  to the library. A bidirectional shifter connects the 5 V controller bus
  to the 3.3 V device side. The BH1750 address pin is high, and the AS5600
  direction pin is low.
- The SSD1306 lesson uses the page API. See the [SSD1306 API reference](circuit-api/ssd1306.md)
  for buffered drawing, text, and console output.

## Firmware sources

The device pages give each function’s arguments, result, and usage in all
five languages. These programs show the calls in order on a complete circuit.

| Device | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| MAX7219 | [BASIC](../examples/circuit/atmega328p/max7219-ack.bas) | [BASIC](../examples/circuit/atmega328p/max7219.bas) | [Logo](../examples/circuit/atmega328p/max7219.lgo) | [Cowgol](../examples/circuit/atmega328p/max7219.cow) | [Pascal](../examples/circuit/atmega328p/max7219.p) |
| MCP3008 | [BASIC](../examples/circuit/atmega328p/mcp3008-ack.bas) | [BASIC](../examples/circuit/atmega328p/mcp3008.bas) | [Logo](../examples/circuit/atmega328p/mcp3008.lgo) | [Cowgol](../examples/circuit/atmega328p/mcp3008.cow) | [Pascal](../examples/circuit/atmega328p/mcp3008.p) |
| BH1750 | [BASIC](../examples/circuit/atmega328p/bh1750-ack.bas) | [BASIC](../examples/circuit/atmega328p/bh1750.bas) | [Logo](../examples/circuit/atmega328p/bh1750.lgo) | [Cowgol](../examples/circuit/atmega328p/bh1750.cow) | [Pascal](../examples/circuit/atmega328p/bh1750.p) |
| AS5600 | [BASIC](../examples/circuit/atmega328p/as5600-ack.bas) | [BASIC](../examples/circuit/atmega328p/as5600.bas) | [Logo](../examples/circuit/atmega328p/as5600.lgo) | [Cowgol](../examples/circuit/atmega328p/as5600.cow) | [Pascal](../examples/circuit/atmega328p/as5600.p) |
| SSD1306 | [BASIC](../examples/circuit/atmega328p/ssd1306-ack.bas) | [BASIC](../examples/circuit/atmega328p/ssd1306.bas) | [Logo](../examples/circuit/atmega328p/ssd1306.lgo) | [Cowgol](../examples/circuit/atmega328p/ssd1306.cow) | [Pascal](../examples/circuit/atmega328p/ssd1306.p) |

## Build and replay

Use the [AVR compiler and ACK setup](atmega328p-i2c-peripherals.md#build-and-replay).
Build from CrispLib with the device name. Both boards use the result.

```sh
tools/build-atmega328p-circuit.sh /tmp/avr-mcp3008 mcp3008
tools/build-atmega328p-ack-circuit.sh mcp3008 /tmp/avr-mcp3008
```

From Brickwright, pass one of the emitted language images to the verifier.
It compares two cold boots and checks the SPI device behavior in the table.
Each I²C device is replayed with an address NACK, held SCL, and held SDA.
The verifier also checks idle voltage, timing, wire traffic, and pin release.
Coverage is for the wired simulator.

```sh
node scripts/verify-crisplib-avr-spi-devices.mjs uno mcp3008 /tmp/avr-mcp3008/crispbasic.hex
node scripts/verify-crisplib-avr-spi-devices.mjs nano mcp3008 /tmp/avr-mcp3008/crispbasic.hex
```

For an edited CrispBASIC program, open the matching circuit and choose **Export
CrispLib firmware project…** with the corresponding board and device profile.
Build the extracted ZIP with `sh build.sh` and load `build/crispbasic-result.json`
back into the same Code project. [Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)

## Two MAX7219 matrices

In **Circuit → Examples**, search for **Two MAX7219 matrices**. Choose
**Arduino Uno** or **Arduino Nano**, then choose ACK EM BASIC,
CrispBASIC, CrispLogo, Cowgol, or ACK Pascal. Start Sim mode. The first
matrix shows one pixel in its last row at intensity 4. The second shows
two pixels in its first row and one in its last row at intensity 2.

To edit the example, open **Code → Examples library** and search for the
same title. Choose a language and select **Run in Circuit**. This route
uses the Circuit simulator’s GPIO provider. The example runs on Uno, classic
Nano, Mega, Pico RP2040, ESP8266, micro:bit, STM32F030, and STC89C52RC.
The 3.3 V fixtures add a 74HCT245 between the controller and the 5 V matrix inputs.

| Connection | Wire it to |
| --- | --- |
| D11 | DIN on the first matrix |
| DOUT on the first matrix | DIN on the second matrix |
| D13 | CLK on both matrices |
| D10 | LOAD on both matrices |
| 5 V and ground | Both matrices |

Use [MatrixSelect, MatrixPairBegin, and MatrixPairRow](circuit-api/max7219.md#functions)
to select the pins, set separate brightness levels, and write different pixel masks
to the same row. The library clocks the far panel’s word first and latches both
words with one rising edge on LOAD.
[MAX7219 datasheet](https://www.analog.com/media/en/technical-documentation/data-sheets/MAX7219-MAX7221.pdf)

| Language | Complete firmware example |
| --- | --- |
| ACK EM BASIC | [max7219-chain-ack.bas](../examples/circuit/atmega328p/max7219-chain-ack.bas) |
| CrispBASIC | [max7219-chain.bas](../examples/circuit/atmega328p/max7219-chain.bas) |
| CrispLogo | [max7219-chain.lgo](../examples/circuit/atmega328p/max7219-chain.lgo) |
| Cowgol | [max7219-chain.cow](../examples/circuit/atmega328p/max7219-chain.cow) |
| ACK Pascal | [max7219-chain.p](../examples/circuit/atmega328p/max7219-chain.p) |

Use the [AVR compiler and ACK setup](atmega328p-i2c-peripherals.md#build-and-replay).
The same five HEX files run on either board.
For edited CrispBASIC source, export the matching **Two MAX7219 matrices**
firmware profile for Uno or Nano. Use the [ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
to build and load the edited program.

```sh
tools/build-atmega328p-circuit.sh /tmp/avr-matrix-pair max7219-chain
tools/build-atmega328p-ack-circuit.sh max7219-chain /tmp/avr-matrix-pair
```

From Brickwright, run the wired checks for all five images on both boards.
With DOUT disconnected, the near panel keeps its pixels and the far
panel stays in shutdown. The MAX7219 connection has no readback, so the
program can complete successfully with the wire open.

```sh
node scripts/verify-crisplib-avr-max7219-chain.mjs
```
