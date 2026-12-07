# Character LCD and I²C peripherals on STM32F030 and STM32G030

In Brickwright, open **Circuit → Examples** and search for **STM32 I²C
peripherals** (F030) or **STM32G030 I²C peripherals**. Choose a language and
switch to **Sim mode**. The LCD shows `CRISP` on its first row and
`OK` starting in the third column of its second row. The expander lights
an LED, the clock seconds register reads 12, and the DAC holds code 3072.
The program verifies that a write to byte 255 is retained by one EEPROM
and blocked on the write-protected device.

Each card supplies a board-specific schematic and a native flash image.
The two boards share the source and Circuit API. The intended physical
parts are STM32F030F4 and STM32G030C6. Qualification uses the wired Circuit
simulator. Physical board measurements are pending.

## Wiring

| Connection | Bench |
| --- | --- |
| PA0 and PA1 | SCL and SDA on the 3.3 V side of a bidirectional I²C level shifter. The STM32 holds the output latches low and switches each pin between input and output to release or pull down the bus. |
| 3.3 V and 5 V | Power the STM32 and low side of the shifter from 3.3 V. Power the peripheral bus and high side from 5 V, with a common ground and pull-ups on both sides. A PCF8574 running at 5 V specifies a minimum I²C high of 0.7 × VDD. |
| PCF8574 at `0x20` | All three straps low. P2 drives the active-low LED. |
| PCF8574 at `0x27` | All three straps high. P0 → RS, P1 → R/W, P2 → E, P3 → backlight control, P4–P7 → D4–D7 on the simulated 16×2 HD44780. Match the pin map of the physical backpack. |
| DS3231 at `0x68` | Shared I²C lines and ground. |
| MCP4725 at `0x61` | Shared I²C lines and ground. DAC OUT is measured against ground. |
| AT24C02 at `0x50` and `0x51` | Give the parts different address straps. Tie write protect low on the first and high on the second. |
| PA9 | USART1 TX, 115200 baud, 8-N-1, for the firmware result. |

[PCF8574 electrical characteristics](https://www.nxp.com/docs/en/data-sheet/PCF8574_PCF8574A.pdf#page=16) ·
[F030 pin and clock guide](stm32f030-spi-sensors.md) ·
[G030 pin and clock guide](stm32g030-circuit.md)

## Services

The firmware links the [STM32 I²C port](../c/ports/stm32f030/i2c-peripheral-circuit.c)
and the [shared I²C service implementation](../c/core/i2c-peripheral-circuit.h).
The [HD44780 C driver](../c/core/hd44780.c) sends each character as two
four-bit transfers using the [PCF8574 driver](../c/core/pcf8574.c).
The [clock, DAC and EEPROM driver](../c/core/i2c_peripherals.c) implements
the remaining transactions.

Supply zero for unused arguments. Addresses are seven-bit values. The
pin pair is `SCL = 0`, `SDA = 1`. The packed bus ID is
`SCL * 128 + SDA = 1`. Writes and initializers return 0 on success.
Reads return the value described below. An invalid argument or state
returns −1, a held line that times out returns −2, and a missing
address that does not acknowledge returns −3.

| Service | Arguments after service number | Behavior |
| --- | --- | --- |
| 4 · Wait | milliseconds | Delay 0–32767 ms using TIM14. |
| 8 · PCF read | SCL, SDA, address | Return the eight sampled pin states. |
| 9 · PCF write | SCL, SDA, address, byte | Write the port latch. A zero drives a pin low and a one releases it to the expander’s pull-up. |
| 10 · LCD init | SCL, SDA, backpack address, backlight | Initialize 4-bit mode, clear the screen and enable the display. Backlight is 0 or 1. |
| 11 · LCD seek | row, column | Move the cursor. Rows are 0–1 and columns are 0–15. |
| 12 · LCD put | byte | Write one character and advance the cursor. The LCD interprets the byte using its character ROM. For example, 67 writes `C`. |
| 13 · LCD clear | none | Clear both rows and return the cursor to row 0, column 0. |
| 14 · RTC snapshot | SCL, SDA | Read and validate all seven calendar fields in one transaction. |
| 15 · RTC field | field | Return the given field from the last successful snapshot. Fields 0–6 are seconds, minutes, hours, weekday, date, month and two-digit year. |
| 16 · RTC set | SCL, SDA, field, value | Write a decimal field after checking its range. |
| 17 · RTC property | SCL, SDA, 1 | Return temperature in quarter degrees Celsius with a bias of 512. Subtract 512 then divide by 4. |
| 18 · DAC write | SCL, SDA, address, code | Set a volatile code between 0 and 4095. For a 5 V reference, 3072 gives about 3.75 V. |
| 19 · DAC read | SCL, SDA, address | Read the current 12-bit DAC register back. |
| 20 · EEPROM read | packed bus ID, address, offset | Return the byte at offset 0–255. |
| 21 · EEPROM write | packed bus ID, address, offset, byte | Send a byte write and wait 5 ms. Read the byte back to verify it was stored, since a write-protected part can still acknowledge. |

## Write text in each language

For whole-string native STM32 examples, see the [20×4 LCD guide](stm32-lcd20.md).

Initialize once and seek before each line. These examples send the first
character after initialization. The linked complete programs write both
lines and exercise all five peripherals.

| Language | Write C at row 0, column 0 after initialization | Full example |
| --- | --- | --- |
| ACK EM BASIC | Set `OP%=12:A%=67:B%=0:C%=0:D%=0` and `CALL clbcircuit(OP%,A%,B%,C%,D%,R%)`. | [ACK EM BASIC](../examples/circuit/stm32f030/i2c-peripherals-ack.bas) |
| CrispBASIC | `R% = FNclcircuit(12,ASC("C"),0,0,0)` | [CrispBASIC](../examples/circuit/stm32f030/i2c-peripherals.bas) |
| CrispLogo | `make "result (clcircuit 12 67 0 0 0)` | [CrispLogo](../examples/circuit/stm32f030/i2c-peripherals.lgo) |
| Cowgol | `LcdText(0, 0, "C");` uses the example's cursor and string helper. | [Cowgol](../examples/circuit/stm32f030/i2c-peripherals.cow) |
| ACK Pascal | `result := clcircuit(12, ord('C'), 0, 0, 0);` | [ACK Pascal](../examples/circuit/stm32f030/i2c-peripherals.p) |

For a string API in the Circuit-hosted CrispBASIC editor, use
[`FNcllcdtext`](circuit-api-examples.md#writing-text-to-the-hd44780). The
native STM32 firmware examples use the compact target toolchains. Cowgol
passes a literal string to its helper. CrispBASIC uses `ASC` on character
literals to fit the portable-integer profile.

## Build and test

Set up the [ARM and language compilers](stm32f030-spi-sensors.md#build-and-verify).
Each board build emits `ack-basic.bin`, `crispbasic.bin`, `logo.bin`,
`cowgol.bin`, and `pascal.bin`.

```sh
# In CrispLib
for target in stm32f030 stm32g030; do
  tools/build-stm32f030-circuit.sh i2c-peripherals "/tmp/lcd-$target" "$target"
done

# In Brickwright
for target in stm32f030 stm32g030; do
  for consumer in ack-basic crispbasic logo cowgol pascal; do
    node scripts/verify-crisplib-stm32-i2c-peripherals.mjs \
      "/tmp/lcd-$target/$consumer.bin" "$target"
  done
done
```

The replay inspects I²C frames, line voltages, LCD text, DAC voltage,
RTC state and the EEPROM contents. It also tests held SCL and SDA
individually and checks that the program can retry once the line releases.
