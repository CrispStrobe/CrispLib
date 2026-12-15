# Native STC89C52RC SPI and I²C peripherals

[Combined workbenches on STC89](stc89-i2c-workbenches.md).

In Brickwright, open **Circuit → Examples** and search for the part
number. Choose **STC89**, then ACK EM BASIC, CrispBASIC, CrispLogo,
Cowgol, or ACK Pascal. Start the simulation. The program prints
`BUS OK`, `BUS-OK` in CrispLogo, or `BUS 0` in ACK EM BASIC after
its checks pass.

| Device API | Interface | What the example does |
| --- | --- | --- |
| [MAX7219](circuit-api/max7219.md) | 5 V SPI | Initializes raw eight-row mode at intensity 7 and draws an X. |
| [MCP3008](circuit-api/mcp3008.md) | 5 V SPI | Reads codes 512 and 767 on channels 0 and 3, and 512 on differential pair 0. |
| [BH1750](circuit-api/bh1750.md) | I²C 0x5C | Starts continuous high-resolution mode, waits at least 180 ms, and reads 40,000 lux. |
| [AS5600](circuit-api/as5600.md) | I²C 0x36 | Reads raw and filtered angles of 3,072 counts (270°) and magnitude 3,000. |
| [SSD1306](circuit-api/ssd1306.md) | I²C 0x3C | Draws a glyph using five page bytes and writes 0xA5 at page 7, column 127. |

## Wire the circuit

The STC89C52RC uses a 22.1184 MHz oscillator in 12T mode. All parts
share ground.

| STC89 pin | Function | Connection |
| --- | --- | --- |
| P1.2 | SPI clock | MAX7219 CLK or MCP3008 CLK |
| P1.3 | SPI data output | MAX7219 DIN or MCP3008 DIN |
| P1.4 | SPI data input | MCP3008 DOUT. MAX7219 DOUT is unused. |
| P1.6 | SPI select or I²C clock | MAX7219 LOAD or MCP3008 CS, or I²C SCL |
| P1.7 | I²C data | SDA |

The two SPI circuits are separate 5 V fixtures. Fit a 10 kΩ pull-up
on LOAD or CS. The MCP3008 uses a 5 V reference and the input dividers
generate 2.5 V and 3.75 V. The I²C circuits use a 4.7 kΩ pull-up on
each controller-side line and a bidirectional translator to the 3.3 V
peripheral. Tie BH1750 ADDR to 3.3 V and AS5600 DIR to ground.

Pass the Port 1 bit indices to the named calls. For example, use
clock 2, data out 3, select 6 and data in 4 for the MCP3008.
For the I²C calls use SCL 6 and SDA 7. The SSD1306 firmware provides
the page-mode functions. Its full framebuffer and text functions use
the other board profiles listed on the device page.
[MAX7219 datasheet](https://www.analog.com/media/en/technical-documentation/data-sheets/MAX7219-MAX7221.pdf) ·
[MCP3008 datasheet](https://ww1.microchip.com/downloads/aemDocuments/documents/MSLD/ProductDocuments/DataSheets/MCP3004-MCP3008-Data-Sheet-DS20001295.pdf) ·
[BH1750, AS5600 and SSD1306 datasheets](circuit-peripherals.md)

## Source and build

| Device | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| MAX7219 | [BASIC](../examples/circuit/stc89/max7219-ack.bas) | [BASIC](../examples/circuit/stc89/max7219.bas) | [Logo](../examples/circuit/stc89/max7219.lgo) | [Cowgol](../examples/circuit/stc89/max7219.cow) | [Pascal](../examples/circuit/stc89/max7219.p) |
| MCP3008 | [BASIC](../examples/circuit/stc89/mcp3008-ack.bas) | [BASIC](../examples/circuit/stc89/mcp3008.bas) | [Logo](../examples/circuit/stc89/mcp3008.lgo) | [Cowgol](../examples/circuit/stc89/mcp3008.cow) | [Pascal](../examples/circuit/stc89/mcp3008.p) |
| BH1750 | [BASIC](../examples/circuit/stc89/bh1750-ack.bas) | [BASIC](../examples/circuit/stc89/bh1750.bas) | [Logo](../examples/circuit/stc89/bh1750.lgo) | [Cowgol](../examples/circuit/stc89/bh1750.cow) | [Pascal](../examples/circuit/stc89/bh1750.p) |
| AS5600 | [BASIC](../examples/circuit/stc89/as5600-ack.bas) | [BASIC](../examples/circuit/stc89/as5600.bas) | [Logo](../examples/circuit/stc89/as5600.lgo) | [Cowgol](../examples/circuit/stc89/as5600.cow) | [Pascal](../examples/circuit/stc89/as5600.p) |
| SSD1306 | [BASIC](../examples/circuit/stc89/ssd1306-ack.bas) | [BASIC](../examples/circuit/stc89/ssd1306.bas) | [Logo](../examples/circuit/stc89/ssd1306.lgo) | [Cowgol](../examples/circuit/stc89/ssd1306.cow) | [Pascal](../examples/circuit/stc89/ssd1306.p) |

Configure the [STC89 toolchains](stc89-circuit.md#build). The build uses
a host C preprocessor and either the ACK assembler or SDAS8051 for the
transport routines.

```sh
for device in max7219 mcp3008 bh1750 as5600 ssd1306; do
  tools/build-stc89-circuit.sh "/tmp/stc89-$device" "$device"
done
```

For an edited CrispBASIC program, open the matching circuit and source,
choose **Export CrispLib firmware project…**, extract the ZIP, and run
`sh build.sh`. In the same project choose **Load rebuilt CrispLib
firmware…** and select `build/crispbasic-result.json`.

## Simulator verification

From Brickwright, run the wired replay on the native Intel HEX image.

```sh
node scripts/verify-crisplib-stc89-spi-sensors.mjs mcp3008 /tmp/stc89-mcp3008/crispbasic/mcp3008.ihx
```

Each firmware image runs twice from cold boot. The I²C replays check
address NACK and separately hold SCL and SDA low, then verify the
controller releases its port latches. The MCP3008 replay disconnects
MISO and checks that the program rejects the incorrect reading.
The MAX7219 replay disconnects LOAD and verifies that the matrix
receives no writes. SPI provides no address acknowledgment.
The MCP3008 transports completed the measured conversion in about
129 μs, within Microchip's 1.2 ms limit. Physical board qualification
remains pending.

[8051 SPI transport](../c/ports/stc89/spi-transfer.S) ·
[8051 I²C transport](../c/ports/stc89/i2c-transfer.S) ·
[STC89 named I²C provider](../c/ports/stc89/i2c-display-sensors.h)
