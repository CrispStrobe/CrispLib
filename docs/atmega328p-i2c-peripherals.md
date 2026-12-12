# I²C peripherals on the Uno R3 and classic Nano

Open **Circuit → Examples** in Brickwright and search for **CrispLib AVR I²C peripherals**. Choose a language and select **Arduino Uno** or **Arduino Nano** in the chip picker. Switch to **Sim**. The gallery cards landed in Brickwright main with [PR #2695](https://github.com/CrispStrobe/brickwright/pull/2695).

The same 16 MHz ATmega328P HEX file runs on both simulated boards. The fixture uses A5 for SCL and A4 for SDA, with one 4.7 kΩ pull-up to 5 V per line and common ground. The CrispLib digital pin numbers for A5 and A4 are 19 and 18. The adapter reserves Timer 1 for bus timing and uses UART0 at 9600 baud for its completion message.

| Device API | Address | What to look for |
| --- | --- | --- |
| [PCF8574 GPIO expander](circuit-api/pcf8574.md) | `0x20` | Writing `0xfb` sinks current through the LED on P2. Reading the port returns `0xfb`. |
| [HD44780 16×2 display](circuit-api/hd44780.md) | `0x27` (PCF8574 backpack) | The first line reads `CRISP`. The second reads `OK`, starting at column 2, counting from zero. |
| [DS3231 clock](circuit-api/ds3231.md) | `0x68` | The program sets seconds to 12 and reads the clock and temperature. |
| [MCP4725 DAC](circuit-api/mcp4725.md) | `0x61` | Code 3072 produces approximately 3.75 V at a 5 V supply. |
| [AT24C02 EEPROM](circuit-api/at24c02.md) | `0x50` and `0x51` | The writable part stores 195 at byte 255. The write-protected part keeps its original value of 255. |

## Source programs

All five examples use named functions. For the LCD, initialize the display and position the cursor before sending a string. CrispBASIC, Cowgol, and ACK Pascal call the LCD text function. ACK EM BASIC and CrispLogo direct `PRINT` to the display between the LCD capture and restore calls. The [HD44780 API page](circuit-api/hd44780.md) shows the signatures, return values, and examples.

- [ACK EM BASIC](../examples/circuit/atmega328p/i2c-peripherals-ack.bas)
- [CrispBASIC](../examples/circuit/atmega328p/i2c-peripherals.bas)
- [CrispLogo](../examples/circuit/atmega328p/i2c-peripherals.lgo)
- [Cowgol](../examples/circuit/atmega328p/i2c-peripherals.cow)
- [ACK Pascal](../examples/circuit/atmega328p/i2c-peripherals.p)

## Build and replay

Use the [AVR tool setup](atmega328p-spi-sensors.md#build-and-replay) for CrispBASIC, CrispLogo, and Cowgol. The ACK builds use the pinned [EM22/AVR compiler and startup revision](https://github.com/CrispStrobe/ack/tree/133377403/plat/atmega328p) and its compact fixture runtime.

```sh
tools/build-atmega328p-circuit.sh /tmp/crisplib-avr-i2c i2c-peripherals
ACK_AVR_OBJ=/path/to/ack/.obj ACK_AVR_SOURCE=/path/to/ack \
  tools/build-atmega328p-ack-circuit.sh i2c-peripherals /tmp/crisplib-avr-i2c
```

With Brickwright's simulator dependencies installed, replay the firmware from the Brickwright checkout.

```sh
for board in uno nano; do
  for language in ack-basic crispbasic logo cowgol ack-pascal; do
    node scripts/verify-crisplib-stm32-i2c-peripherals.mjs "/tmp/crisplib-avr-i2c/$language.hex" "$board"
  done
done
```

The replay checks two cold boots per image and board, the LCD text and expander LED current, clock value, DAC output, EEPROM contents, NACK at an unused address, repeated STARTs, and EEPROM write-cycle delay. It checks held and released SCL and SDA separately and fails if the firmware drives either wire high. These are native firmware simulator checks. Physical boards and bootloader uploads remain unqualified.

Each of the 20 cold boots produced 119 bus frames and four repeated
STARTs. The DAC measured 3.747 V. The held-wire cases reported an error
within 16.9 ms and left both pins as inputs. Releasing the held wire at
3 ms let the retry start its first bus transaction between 6.24 and
7.50 ms. The tests used bw-board `9b1c1a10` and bw-circuit-ui `fa1266`.

[Brickwright replay results and firmware hashes](https://github.com/CrispStrobe/brickwright/blob/50d403cd0a310871b2f4db7cb9230e2477d78b0c/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#native-atmega328p-5-v-i%C2%B2c-peripherals)
