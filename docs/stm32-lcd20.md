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

Link [lcd_circuit.c](../c/core/lcd_circuit.c) with the board's Circuit
provider and include [lcd_circuit.h](../include/crisp/lcd_circuit.h).
The calls return 0 on success or the first negative error from the
provider. Text follows the display's character ROM.

```c
int result = crisp_lcd_begin(1, 0x27, CRISP_LCD_20X4, 1);
if (!result) result = crisp_lcd_clear();
if (!result) result = crisp_lcd_set_cursor(2, 1);
if (!result) result = crisp_lcd_print("READY");
```

| Call | Behavior |
| --- | --- |
| `crisp_lcd_begin(bus, address, geometry, backlight)` | Bind and initialize. The bus is `SCL * 128 + SDA`, so pass 1 on this STM32 bench. Backlight is 0 or 1. The 16×2 geometry uses the existing LCD initialization service. |
| `crisp_lcd_clear()` | Clear the screen and home the cursor. |
| `crisp_lcd_set_cursor(column, row)` | Validate the coordinates for the selected geometry and move to that position. |
| `crisp_lcd_print(text)` | Write a NUL-terminated string of up to 80 bytes at the current cursor. |
| `crisp_lcd_write(text, length)` | Write exactly the given number of bytes (0–80), useful for counted strings and Pascal arrays. |

The low-level LCD driver keeps its existing 16×2 cursor function and
provides [geometry-aware seek](../include/crisp/hd44780.h) for callers
that already own the I²C bus.

## The five native languages

| Language | Whole-string operation | Complete example |
| --- | --- | --- |
| ACK EM BASIC | Set `MESSAGE$="READY"`, then `CALL clblcdprint(MESSAGE$,STATUS%)`. | [ACK EM BASIC](../examples/circuit/stm32f030/lcd20-ack.bas) |
| CrispBASIC | Select the LCD output once and use `PRINT "READY"`. | [CrispBASIC](../examples/circuit/stm32f030/lcd20.bas) |
| CrispLogo | Select the LCD output once and use `print "READY`. The compact build accepts literal words. | [CrispLogo](../examples/circuit/stm32f030/lcd20.lgo) |
| Cowgol | `Check(LcdPrint("READY"));` | [Cowgol example](../examples/circuit/stm32f030/lcd20.cow) · [Reusable Cowgol binding](../bindings/cowgol/cgen/hd44780.coh) |
| ACK Pascal | Assign `'READY               '` to `message`, then use `crisp_lcd_write(message, 5)`. | [ACK Pascal](../examples/circuit/stm32f030/lcd20.p) |

CrispBASIC and CrispLogo use the STM32 example runtime's output selector
because their compact native compiler profiles have limited string
passing. Circuit service 40 selects the LCD with argument 1. The normal
`PRINT` statements then send their text there. The runtime skips carriage
returns and line feeds. Position the cursor explicitly for each row.
Call service 40 with argument 0 to restore the serial console and receive
the first display write error, if any. This selector is available in the
`lcd20` firmware build.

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
    node scripts/verify-crisplib-stm32-lcd20.mjs \
      "/tmp/lcd20-$target/$consumer.bin" "$target"
  done
done
```

The replay checks the displayed characters and the decoded DDRAM
commands. It also checks that the program reports a rejected backpack
write and releases both I²C lines. This is wired simulator qualification.
