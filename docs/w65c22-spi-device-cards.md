# Individual SPI and I²C devices on the 65C02 / W65C22

In a build from the [CrispWright qualification branch](https://github.com/CrispStrobe/crispwright/tree/feat/crisplib-pico2-dedicated-i2c),
open **Circuit → Examples** and search for the part number. Choose **6502 Breadboard** and one of the five languages. Start the simulator and open the
serial console. Success prints `BUS OK` or `BUS-OK` in CrispLogo.

| Device API | Bus | What the example does |
| --- | --- | --- |
| [MAX7219](circuit-api/max7219.md) | 5 V SPI | Write all eight rows of an X and check the intensity setting. Disconnect LOAD to check that the display stays in shutdown. |
| [MCP3008](circuit-api/mcp3008.md) | 3.3 V SPI | Read CH0 and CH3 in single-ended mode and CH0 minus CH1 in differential mode. Check returned codes, conversion time, and disconnected MISO. |
| [BH1750](circuit-api/bh1750.md) | I²C 0x5C | Wait for the high-resolution measurement and read both bytes of 40,000 lux. |
| [AS5600](circuit-api/as5600.md) | I²C 0x36 | Read raw angle, filtered angle, and magnet magnitude. The fixture’s 270° angle is 3072 counts. |
| [SSD1306](circuit-api/ssd1306.md) | I²C 0x3C | Draw a glyph in page zero and set the last byte in page seven. Check that page eight is rejected. |

## Wiring

The fixtures use a 3.3 V W65C22. CrispBASIC, CrispLogo, and Cowgol run
with the VIA at `$6000` and the ACIA at `$5000` on Eater. ACK EM BASIC
and ACK Pascal use the G-Pascal VIA at `$7FF0` with the PA1 serial
output. CrispWright chooses the memory map for the language.

| Signal | CrispLib pin | Physical connection |
| --- | --- | --- |
| SPI clock | 8 | PB0 |
| SPI MOSI | 9 | PB1 |
| MAX7219 LOAD | 10 | PB2 |
| MCP3008 CS | 11 | PB3 |
| MCP3008 MISO | 12 | PB4 |
| I²C clock | 14 | PB6 |
| I²C data | 15 | PB7 |

- Power the MAX7219 and 74HCT245 from 5 V. Run SCK, MOSI, and LOAD
  through the translator. Share ground with the 3.3 V VIA.
- Use 3.3 V for MCP3008 VDD, VREF, and the resistor dividers. The
  expected conversion codes are 512, 767, and 512.
- Use 3.3 V for BH1750, AS5600, SSD1306, and the 4.7 kΩ I²C pull-ups.
  The BH1750 address pin is high and the AS5600 direction pin is low.
- The SSD1306 lesson uses the page API. See the [SSD1306 API reference](circuit-api/ssd1306.md)
  for buffered drawing, text, and console output.

## Firmware sources

The device pages give each function’s arguments, result, and usage in all
five languages. These programs show the calls in order on a complete circuit.

| Device | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| MAX7219 | [BASIC](../examples/circuit/via-i2c/max7219-ack.bas) | [BASIC](../examples/circuit/via-i2c/max7219.bas) | [Logo](../examples/circuit/via-i2c/max7219.lgo) | [Cowgol](../examples/circuit/via-i2c/max7219.cow) | [Pascal](../examples/circuit/via-i2c/max7219.p) |
| MCP3008 | [BASIC](../examples/circuit/via-i2c/mcp3008-ack.bas) | [BASIC](../examples/circuit/via-i2c/mcp3008.bas) | [Logo](../examples/circuit/via-i2c/mcp3008.lgo) | [Cowgol](../examples/circuit/via-i2c/mcp3008.cow) | [Pascal](../examples/circuit/via-i2c/mcp3008.p) |
| BH1750 | [BASIC](../examples/circuit/via-i2c/bh1750-ack.bas) | [BASIC](../examples/circuit/via-i2c/bh1750.bas) | [Logo](../examples/circuit/via-i2c/bh1750.lgo) | [Cowgol](../examples/circuit/via-i2c/bh1750.cow) | [Pascal](../examples/circuit/via-i2c/bh1750.p) |
| AS5600 | [BASIC](../examples/circuit/via-i2c/as5600-ack.bas) | [BASIC](../examples/circuit/via-i2c/as5600.bas) | [Logo](../examples/circuit/via-i2c/as5600.lgo) | [Cowgol](../examples/circuit/via-i2c/as5600.cow) | [Pascal](../examples/circuit/via-i2c/as5600.p) |
| SSD1306 | [BASIC](../examples/circuit/via-i2c/ssd1306-ack.bas) | [BASIC](../examples/circuit/via-i2c/ssd1306.bas) | [Logo](../examples/circuit/via-i2c/ssd1306.lgo) | [Cowgol](../examples/circuit/via-i2c/ssd1306.cow) | [Pascal](../examples/circuit/via-i2c/ssd1306.p) |

## Build and replay

Set up the [65C02 toolchain](w65c22-i2c.md#build-and-replay), then
run the build from CrispLib with the device name. Each language produces
a separate 32 KiB ROM in the output directory.

```sh
tools/build-w65c22-i2c-examples.sh /tmp/via-mcp3008 mcp3008
```

From CrispWright, pass one of the emitted ROMs and its memory map to
the verifier. It repeats a cold boot, checks SPI signals and outputs,
and exercises a disconnected LOAD or MISO. The I²C replays check
traffic, timing, address NACK, and each held line. Coverage is for
the wired simulator.

```sh
node scripts/verify-crisplib-via-spi-devices.mjs eater mcp3008 /tmp/via-mcp3008/crispbasic.rom
node scripts/verify-crisplib-via-spi-devices.mjs gpascal mcp3008 /tmp/via-mcp3008/ack-basic.rom
```

For an edited CrispBASIC program, open the matching circuit and choose
**Export CrispLib firmware project…** with the corresponding W65C22 profile.
Build the extracted ZIP with `sh build.sh` and load
`build/crispbasic-result.json` into the same Code project.
[Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
