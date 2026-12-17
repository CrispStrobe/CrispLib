# Individual SPI and I²C devices on Pico and Pico 2

In a build from the [Brickwright qualification branch](https://github.com/CrispStrobe/brickwright/tree/feat/crisplib-pico2-dedicated-i2c),
open **Circuit → Examples** and search for the part number. Choose **Pico** or
**Pico 2** and one of the five languages. Start the simulator and open the
serial console. Success prints `BUS OK`, `BUS-OK` in CrispLogo, or `BUS 0` in ACK EM BASIC.

| Device API | Bus | What the example does |
| --- | --- | --- |
| [MAX7219](circuit-api/max7219.md) | 5 V SPI | Write all eight rows of an X and check the intensity setting. Disconnect LOAD to check that the display stays in shutdown. |
| [MCP3008](circuit-api/mcp3008.md) | 3.3 V SPI | Read CH0 and CH3 in single-ended mode and CH0 minus CH1 in differential mode. Check returned codes, conversion time, and disconnected MISO. |
| [BH1750](circuit-api/bh1750.md) | I²C 0x5C | Wait for the high-resolution measurement and read both bytes of 40,000 lux. |
| [AS5600](circuit-api/as5600.md) | I²C 0x36 | Read raw angle, filtered angle, and magnet magnitude. The fixture’s 270° angle is 3072 counts. |
| [SSD1306](circuit-api/ssd1306.md) | I²C 0x3C | Draw a glyph in page zero and set the last byte in page seven. Check that page eight is rejected. |

## Wiring

- Both SPI examples use GP18 for SCK and GP19 for MOSI. MAX7219 LOAD uses GP17.
  The matrix and 74HCT245 use a 5 V rail. The buffer shifts the three
  Pico output signals to 5 V.
- MCP3008 uses GP20 for CS and GP16 for MISO. VDD, VREF, and the dividers
  use 3.3 V. The expected conversions are 512, 767, and 512 in that order.
- BH1750, AS5600, and SSD1306 use GP5 for SCL and GP4 for SDA, with 4.7 kΩ
  pull-ups to 3.3 V. The BH1750 address pin is high. The AS5600 direction
  pin is low.
- The SSD1306 lesson uses the page API. See the [SSD1306 API reference](circuit-api/ssd1306.md)
  for buffered drawing, text, and console output.

## Firmware sources

The device pages give each function’s arguments, result, and usage in all
five languages. These programs show the calls in order on a complete circuit.

| Device | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| MAX7219 | [BASIC](../examples/circuit/pico-i2c/max7219-ack.bas) | [BASIC](../examples/circuit/pico-i2c/max7219.bas) | [Logo](../examples/circuit/pico-i2c/max7219.lgo) | [Cowgol](../examples/circuit/pico-i2c/max7219.cow) | [Pascal](../examples/circuit/pico-i2c/max7219.p) |
| MCP3008 | [BASIC](../examples/circuit/pico-i2c/mcp3008-ack.bas) | [BASIC](../examples/circuit/pico-i2c/mcp3008.bas) | [Logo](../examples/circuit/pico-i2c/mcp3008.lgo) | [Cowgol](../examples/circuit/pico-i2c/mcp3008.cow) | [Pascal](../examples/circuit/pico-i2c/mcp3008.p) |
| BH1750 | [BASIC](../examples/circuit/pico-i2c/bh1750-ack.bas) | [BASIC](../examples/circuit/pico-i2c/bh1750.bas) | [Logo](../examples/circuit/pico-i2c/bh1750.lgo) | [Cowgol](../examples/circuit/pico-i2c/bh1750.cow) | [Pascal](../examples/circuit/pico-i2c/bh1750.p) |
| AS5600 | [BASIC](../examples/circuit/pico-i2c/as5600-ack.bas) | [BASIC](../examples/circuit/pico-i2c/as5600.bas) | [Logo](../examples/circuit/pico-i2c/as5600.lgo) | [Cowgol](../examples/circuit/pico-i2c/as5600.cow) | [Pascal](../examples/circuit/pico-i2c/as5600.p) |
| SSD1306 | [BASIC](../examples/circuit/pico-i2c/ssd1306-ack.bas) | [BASIC](../examples/circuit/pico-i2c/ssd1306.bas) | [Logo](../examples/circuit/pico-i2c/ssd1306.lgo) | [Cowgol](../examples/circuit/pico-i2c/ssd1306.cow) | [Pascal](../examples/circuit/pico-i2c/ssd1306.p) |

## Build and replay

Set up the [Pico SDK and compilers](pico-gpio-peripherals.md#build-and-replay).
Run the build from CrispLib with the device and board you want.

```sh
tools/build-pico-circuit.sh mcp3008 /tmp/pico-mcp3008 pico
tools/build-pico-circuit.sh mcp3008 /tmp/pico2-mcp3008 pico2
```

From Brickwright, pass one of the five emitted language images to the verifier.
It compares two cold boots and checks the SPI device behavior in the table.
Each I²C case checks idle voltage, clock timing and wire traffic, plus an
address NACK and a separate run with each bus line held low. Coverage is for
the wired simulator.

```sh
node scripts/verify-crisplib-pico-spi-devices.mjs mcp3008 /tmp/pico-mcp3008/crispbasic.uf2 --pico
node scripts/verify-crisplib-pico-spi-devices.mjs mcp3008 /tmp/pico2-mcp3008/crispbasic.elf
```

For an edited CrispBASIC program, open the matching circuit and choose **Export
CrispLib firmware project…** with the corresponding board and device profile.
Build the extracted ZIP with `sh build.sh` and load `build/crispbasic-result.json`
back into the original Code project. [Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)

## Two MAX7219 matrices

Use the same GP17, GP18, and GP19 connections and 74HCT245 level shifter as the
single-matrix circuit above. The two modules share the buffered LOAD and CLK
signals, the 5 V supply, and ground. Connect buffered MOSI to DIN on the near
module and connect its DOUT to DIN on the far module. Both ends of the DOUT
connection are on the 5 V side.

The [MAX7219 API reference](circuit-api/max7219.md) explains how to select the
three pins, set separate brightness levels with MatrixPairBegin, and draw
separate row patterns with MatrixPairRow. These complete programs draw one
pixel on the near display and three on the far display.

| ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- |
| [Source](../examples/circuit/pico-i2c/max7219-chain-ack.bas) | [Source](../examples/circuit/pico-i2c/max7219-chain.bas) | [Source](../examples/circuit/pico-i2c/max7219-chain.lgo) | [Source](../examples/circuit/pico-i2c/max7219-chain.cow) | [Source](../examples/circuit/pico-i2c/max7219-chain.p) |

Use the same SDK and compiler setup to build the pair programs.

    tools/build-pico-circuit.sh max7219-chain /tmp/pico-matrix-pair pico
    tools/build-pico-circuit.sh max7219-chain /tmp/pico2-matrix-pair pico2

Use the UF2 for Pico and the ELF for Pico 2 in Brickwright.
The wired simulator checks both panels' row data, brightness, and shutdown
state. Disconnect DOUT and run again to see the same near pixels while the
far panel stays in shutdown.

Two independent builds reproduced all ten UF2 images and the five Pico 2
ELFs byte-for-byte. The table gives the highest programmed flash offset
plus one, including UF2 block padding and any gap before the Pico 2 ACK
payload. Static RAM is the initialized and zero-initialized data reported
by the linkers, including the separately linked ACK payload on Pico 2.
Stack and runtime allocations are additional.

| Language | Pico flash span (bytes) | Pico static RAM (bytes) | Pico 2 flash span (bytes) | Pico 2 static RAM (bytes) |
| --- | ---: | ---: | ---: | ---: |
| ACK EM BASIC | 79,104 | 1,912 | 143,872 | 3,140 |
| CrispBASIC | 16,640 | 1,768 | 16,384 | 1,380 |
| CrispLogo | 28,928 | 3,444 | 28,928 | 3,056 |
| Cowgol | 16,896 | 2,844 | 16,384 | 2,456 |
| ACK Pascal | 57,600 | 2,496 | 122,368 | 3,724 |

Each of the ten language and board combinations passed both connected and
open-DOUT tests in the wired simulator. The program still reports success
with DOUT open because the MAX7219 has no register readback.
