# Individual SPI and I²C devices on STM32F030 and STM32G030

In a build from the [Brickwright qualification branch](https://github.com/CrispStrobe/brickwright/tree/feat/crisplib-pico2-dedicated-i2c),
open **Circuit → Examples** and search for the part number. Choose **STM32F030** or **STM32G030** and one of the five languages. Start the simulator and open the
serial console. Success prints `BUS OK` or `BUS-OK` in CrispLogo.

| Device API | Bus | What the example does |
| --- | --- | --- |
| [MAX7219](circuit-api/max7219.md) | 5 V SPI | Write all eight rows of an X and check the intensity setting. Disconnect LOAD to check that the display stays in shutdown. |
| [MCP3008](circuit-api/mcp3008.md) | 3.3 V SPI | Read CH0 and CH3 in single-ended mode and CH0 minus CH1 in differential mode. Check returned codes, conversion time, and disconnected MISO. |
| [BH1750](circuit-api/bh1750.md) | I²C 0x5C | Wait for the high-resolution measurement and read both bytes of 40,000 lux. |
| [AS5600](circuit-api/as5600.md) | I²C 0x36 | Read raw angle, filtered angle, and magnet magnitude. The fixture’s 270° angle is 3072 counts. |
| [SSD1306](circuit-api/ssd1306.md) | I²C 0x3C | Draw a glyph in page zero and set the last byte in page seven. Check that page eight is rejected. |

## Wiring

The STM32F030F4 and STM32G030C6 examples use the same GPIO assignments.
Connect both VDD and VDDA to 3.3 V.

- Both SPI examples use PA2 for SCK and PA3 for MOSI. MAX7219 LOAD uses PA5.
  The matrix and 74HCT245 use a 5 V rail. The buffer shifts the three
  STM32 output signals to 5 V. Share ground between the two rails.
- MCP3008 uses PA6 for CS and PA4 for MISO. VDD, VREF, and the dividers
  use 3.3 V. The expected conversions are 512, 767, and 512 in that order.
- BH1750, AS5600, and SSD1306 use PA0 for SCL and PA1 for SDA, with 4.7 kΩ
  pull-ups to 3.3 V. The BH1750 address pin is high. The AS5600 direction
  pin is low.
- The SSD1306 lesson uses the page API. See the [SSD1306 API reference](circuit-api/ssd1306.md)
  for buffered drawing, text, and console output.

## Firmware sources

The device pages give each function’s arguments, result, and usage in all
five languages. These programs show the calls in order on a complete circuit.

| Device | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| MAX7219 | [BASIC](../examples/circuit/stm32f030/max7219-ack.bas) | [BASIC](../examples/circuit/stm32f030/max7219.bas) | [Logo](../examples/circuit/stm32f030/max7219.lgo) | [Cowgol](../examples/circuit/stm32f030/max7219.cow) | [Pascal](../examples/circuit/stm32f030/max7219.p) |
| MCP3008 | [BASIC](../examples/circuit/stm32f030/mcp3008-ack.bas) | [BASIC](../examples/circuit/stm32f030/mcp3008.bas) | [Logo](../examples/circuit/stm32f030/mcp3008.lgo) | [Cowgol](../examples/circuit/stm32f030/mcp3008.cow) | [Pascal](../examples/circuit/stm32f030/mcp3008.p) |
| BH1750 | [BASIC](../examples/circuit/stm32f030/bh1750-ack.bas) | [BASIC](../examples/circuit/stm32f030/bh1750.bas) | [Logo](../examples/circuit/stm32f030/bh1750.lgo) | [Cowgol](../examples/circuit/stm32f030/bh1750.cow) | [Pascal](../examples/circuit/stm32f030/bh1750.p) |
| AS5600 | [BASIC](../examples/circuit/stm32f030/as5600-ack.bas) | [BASIC](../examples/circuit/stm32f030/as5600.bas) | [Logo](../examples/circuit/stm32f030/as5600.lgo) | [Cowgol](../examples/circuit/stm32f030/as5600.cow) | [Pascal](../examples/circuit/stm32f030/as5600.p) |
| SSD1306 | [BASIC](../examples/circuit/stm32f030/ssd1306-ack.bas) | [BASIC](../examples/circuit/stm32f030/ssd1306.bas) | [Logo](../examples/circuit/stm32f030/ssd1306.lgo) | [Cowgol](../examples/circuit/stm32f030/ssd1306.cow) | [Pascal](../examples/circuit/stm32f030/ssd1306.p) |

## Build and replay

Set up the [STM32 toolchain](stm32f030-spi-sensors.md#build-and-verify).
Run the builds from CrispLib. Change the part name to build another example.

```sh
tools/build-stm32f030-circuit.sh mcp3008 /tmp/stm32f030-mcp3008 stm32f030
tools/build-stm32f030-circuit.sh mcp3008 /tmp/stm32g030-mcp3008 stm32g030
```

From Brickwright, pass one of the emitted language images to the verifier.
It compares two cold boots and checks the SPI device behavior in the table.
For I²C devices, it checks idle voltage, bus timing, wire traffic, an address
NACK, and a separate run with each bus line held low. Coverage is for the
wired simulator.

```sh
node scripts/verify-crisplib-stm32-spi-devices.mjs stm32f030 mcp3008 /tmp/stm32f030-mcp3008/crispbasic.bin
node scripts/verify-crisplib-stm32-spi-devices.mjs stm32g030 mcp3008 /tmp/stm32g030-mcp3008/crispbasic.bin
```

For an edited CrispBASIC program, open the matching circuit and choose
**Export CrispLib firmware project…** with the corresponding STM32 board
and part. Build the extracted ZIP with `sh build.sh` and load
`build/crispbasic-result.json` into the same Code project.
[Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
