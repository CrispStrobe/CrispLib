# Print text on an HD44780 character LCD

In Brickwright, open **Circuit → Examples** and search for **20×4 LCD
text**. Choose STM32F030 or STM32G030 and a language, then switch to
**Sim mode**. The display shows four strings. The last, `EDGE!`, ends at
column 19 on row 3. These examples use native firmware in all five
languages.

The API follows the usual character display sequence. Begin with the bus,
backpack address, geometry, and backlight. Clear the display if needed.
Set the cursor with the **column first, row second**, then write a string.

## Wiring and geometry

Use PA0 for SCL and PA1 for SDA. Connect those pins and the 3.3 V rail to
the low side of a bidirectional I²C level shifter. Power the PCF8574
backpack and the high side at 5 V, with a common ground. The bench uses
address `0x27` and PCF8574 outputs P0/P1/P2/P3 for RS/RW/E/backlight and
P4–P7 for D4–D7. PA9 is USART1 TX at 115200 baud for the result message.
[STM32 I²C wiring and backpack pin map](stm32-i2c-peripherals.md#wiring)

| Geometry | Columns and rows | First DDRAM address of each row |
| --- | --- | --- |
| `CRISP_LCD_16X2` (0) | 16 columns, 2 rows | `0x00`, `0x40` |
| `CRISP_LCD_20X4` (1) | 20 columns, 4 rows | `0x00`, `0x40`, `0x14`, `0x54` |

Both geometries initialize the controller in two-line mode internally.
Set the cursor before each row, since the four physical rows share two
controller address ranges. [20×4 module DDRAM mapping](https://orientdisplay.com/knowledge-base/reference/standard-character-lcd-configurations/)

## C device API

The [HD44780 device reference](circuit-api/hd44780.md) documents the
native and compact interfaces. Its five language panels show the
whole-string and byte-level operations.

## The five native languages

| Language | Complete firmware program |
| --- | --- |
| ACK EM BASIC | [lcd20-ack.bas](../examples/circuit/stm32f030/lcd20-ack.bas) |
| CrispBASIC | [lcd20.bas](../examples/circuit/stm32f030/lcd20.bas) |
| CrispLogo | [lcd20.lgo](../examples/circuit/stm32f030/lcd20.lgo) |
| Cowgol | [lcd20.cow](../examples/circuit/stm32f030/lcd20.cow) |
| ACK Pascal | [lcd20.p](../examples/circuit/stm32f030/lcd20.p) |

## Build and replay

Use the [STM32 toolchain setup](stm32f030-spi-sensors.md#build-and-verify).

```sh
# In CrispLib
for target in stm32f030 stm32g030; do
  tools/build-stm32f030-circuit.sh lcd20 "/tmp/lcd20-$target" "$target"
done

# In Brickwright
for target in stm32f030 stm32g030; do
  for consumer in ack-basic crispbasic logo cowgol pascal; do
    node scripts/verify-crisplib-lcd20-firmware.mjs \
      "/tmp/lcd20-$target/$consumer.bin" "$target"
  done
done
```

The replay checks the displayed characters and the decoded DDRAM
commands. It also checks that the program reports a rejected backpack
write and releases both I²C lines. This is wired simulator qualification.
