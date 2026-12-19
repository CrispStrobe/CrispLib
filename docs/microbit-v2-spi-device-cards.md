# Individual SPI and I²C devices on micro:bit V2

In a build from the [CrispWright qualification branch](https://github.com/CrispStrobe/crispwright/tree/feat/crisplib-pico2-dedicated-i2c),
open **Circuit → Examples** and search for the part number. Choose **micro:bit V2** and one of the five languages. Start the simulator and open the
serial console. Success prints `BUS OK` or `BUS-OK` in CrispLogo.

| Device API | Bus | What the example does |
| --- | --- | --- |
| [MAX7219](circuit-api/max7219.md) | 5 V SPI | Write all eight rows of an X and check the intensity setting. Disconnect LOAD to check that the display stays in shutdown. |
| [MCP3008](circuit-api/mcp3008.md) | 3.3 V SPI | Read CH0 and CH3 in single-ended mode and CH0 minus CH1 in differential mode. Check returned codes, conversion time, and disconnected MISO. |
| [BH1750](circuit-api/bh1750.md) | I²C 0x5C | Wait for the high-resolution measurement and read both bytes of 40,000 lux. |
| [AS5600](circuit-api/as5600.md) | I²C 0x36 | Read raw angle, filtered angle, and magnet magnitude. The fixture’s 270° angle is 3072 counts. |
| [SSD1306](circuit-api/ssd1306.md) | I²C 0x3C | Draw a glyph in page zero and set the last byte in page seven. Check that page eight is rejected. |

## Wiring

- Both SPI examples use P13 for SCK and P15 for MOSI. MAX7219 LOAD uses P12.
  The matrix and 74HCT245 use a 5 V rail. The buffer shifts the three
  micro:bit output signals to 5 V. Share ground between the two rails.
- MCP3008 uses P16 for CS and P14 for MISO. VDD, VREF, and the dividers
  use 3.3 V. The expected conversions are 512, 767, and 512 in that order.
- BH1750, AS5600, and SSD1306 use P0 for SCL and P1 for SDA, with 4.7 kΩ
  pull-ups to 3.3 V. The BH1750 address pin is high. The AS5600 direction
  pin is low.
- The SSD1306 lesson uses the page API. See the [SSD1306 API reference](circuit-api/ssd1306.md)
  for buffered drawing, text, and console output.

## Firmware sources

The device pages give each function’s arguments, result, and usage in all
five languages. These programs show the calls in order on a complete circuit.

| Device | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| MAX7219 | [BASIC](../examples/circuit/microbit-v2/max7219-ack.bas) | [BASIC](../examples/circuit/microbit-v2/max7219.bas) | [Logo](../examples/circuit/microbit-v2/max7219.lgo) | [Cowgol](../examples/circuit/microbit-v2/max7219.cow) | [Pascal](../examples/circuit/microbit-v2/max7219.p) |
| MCP3008 | [BASIC](../examples/circuit/microbit-v2/mcp3008-ack.bas) | [BASIC](../examples/circuit/microbit-v2/mcp3008.bas) | [Logo](../examples/circuit/microbit-v2/mcp3008.lgo) | [Cowgol](../examples/circuit/microbit-v2/mcp3008.cow) | [Pascal](../examples/circuit/microbit-v2/mcp3008.p) |
| BH1750 | [BASIC](../examples/circuit/microbit-v2/bh1750-ack.bas) | [BASIC](../examples/circuit/microbit-v2/bh1750.bas) | [Logo](../examples/circuit/microbit-v2/bh1750.lgo) | [Cowgol](../examples/circuit/microbit-v2/bh1750.cow) | [Pascal](../examples/circuit/microbit-v2/bh1750.p) |
| AS5600 | [BASIC](../examples/circuit/microbit-v2/as5600-ack.bas) | [BASIC](../examples/circuit/microbit-v2/as5600.bas) | [Logo](../examples/circuit/microbit-v2/as5600.lgo) | [Cowgol](../examples/circuit/microbit-v2/as5600.cow) | [Pascal](../examples/circuit/microbit-v2/as5600.p) |
| SSD1306 | [BASIC](../examples/circuit/microbit-v2/ssd1306-ack.bas) | [BASIC](../examples/circuit/microbit-v2/ssd1306.bas) | [Logo](../examples/circuit/microbit-v2/ssd1306.lgo) | [Cowgol](../examples/circuit/microbit-v2/ssd1306.cow) | [Pascal](../examples/circuit/microbit-v2/ssd1306.p) |

## Build and replay

Set up the [micro:bit toolchain](microbit-v2-circuit.md#build-and-replay).
Run the build from CrispLib with the device name. Each language's HEX
image goes in its own directory.

```sh
tools/build-microbit-v2-circuit.sh /tmp/microbit-mcp3008 mcp3008
```

From CrispWright, pass one of the emitted images to the verifier. It
compares two cold boots and checks the SPI device behavior in the table.
For I²C devices, it checks idle voltage, bus timing, wire traffic, an
address NACK, and a separate run with each bus line held low. Coverage is
for the wired simulator.

```sh
node scripts/verify-crisplib-microbit-spi-devices.mjs mcp3008 /tmp/microbit-mcp3008/crispbasic/mcp3008.hex
```

For an edited CrispBASIC program, open the matching circuit and choose
**Export CrispLib firmware project…** with the corresponding micro:bit V2
profile. Build the extracted ZIP with `sh build.sh` and load
`build/crispbasic-result.json` into the same Code project.
[Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)


## Two MAX7219 matrices

Use P12 (LOAD), P13 (CLK), and P15 (DIN) on the 3.3 V side of the
74HCT245. Connect both panels to the same 5 V supply and to buffered LOAD
and CLK. The first panel takes buffered DIN. Connect its DOUT to DIN on
the second panel. Connect the controller and panel grounds.

The [MAX7219 API reference](circuit-api/max7219.md) explains how to select
the pins with MatrixSelect, set both brightness levels with MatrixPairBegin,
and write a different mask for each panel with MatrixPairRow. These programs
draw one bright pixel on the near panel and three dimmer pixels on the far
panel.

| ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- |
| [Source](../examples/circuit/microbit-v2/max7219-chain-ack.bas) | [Source](../examples/circuit/microbit-v2/max7219-chain.bas) | [Source](../examples/circuit/microbit-v2/max7219-chain.lgo) | [Source](../examples/circuit/microbit-v2/max7219-chain.cow) | [Source](../examples/circuit/microbit-v2/max7219-chain.p) |

Use the same compiler setup as the single-panel examples to build
the HEX images.

    tools/build-microbit-v2-circuit.sh /tmp/microbit-matrix-pair max7219-chain

The wired simulator checks each panel's pixel rows, brightness, and
shutdown. Remove the DOUT connection and restart to see the near panel
continue drawing while the far panel stays in shutdown.

Two independent builds reproduced all five HEX images byte-for-byte.
Every language passed with DOUT connected and open in the wired simulator.

| Language | Programmed flash span (bytes) | Static RAM (bytes) |
| --- | ---: | ---: |
| ACK EM BASIC | 35,656 | 148 |
| CrispBASIC | 6,492 | 492 |
| CrispLogo | 11,348 | 1,792 |
| Cowgol | 6,688 | 1,576 |
| ACK Pascal | 35,656 | 2,212 |

Flash includes the gap before the provider in each ACK image. Static
RAM includes initialized and zero-initialized data in the application and
provider. Stack and runtime allocations are additional.
