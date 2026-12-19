# Shift registers, keypad, display, and TMP36

Open **Circuit → Examples** in CrispWright and search for the part. On the Uno R3 fixture, choose ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, or ACK Pascal. The same programs are available from the Code editor under the **Circuit** target.

| Device API | Fixture wiring and expected response |
| --- | --- |
| [74HC595](circuit-api/74hc595.md) | D11 feeds SER, D13 clocks SRCLK, and D10 pulses RCLK. QA through QH show the byte written. Keep /SRCLR high and /OE low. |
| [74HC165](circuit-api/74hc165.md) | D12 reads QH, D13 drives CLK, and D10 drives /SH/LD. Ground CLK INH and SER. With A, C, F, and H high, the loaded byte is 165. |
| [Seven-segment display](circuit-api/seven-segment.md) | QA through QG drive A through G. The simulator arranges seven individual LEDs in the shape of one common-cathode digit, with an individual resistor for each segment. |
| [4×4 keypad](circuit-api/keypad-4x4.md) | D2–D5 drive R0 through R3 and D6–D9 read C0 through C3. R2/C1 returns 10. The columns use input pull-ups. The simulator part accepts one closed key at a time. |
| [TMP36](circuit-api/tmp36.md) | The TMP36 output feeds MCP3008 CH0. Both devices share the 5 V supply and ground. SPI uses D13/D11/D10/D12. Subtract 500 from the returned millivolts for tenths of a degree Celsius. |

## Board choices

The shift registers, seven-segment digit, and TMP36 have wired examples on
Uno R3, classic Nano, Mega, Pico (RP2040), micro:bit breakout, STM32F030F4,
STC89C52RC, and ESP8266. The keypad also works on those boards with the
exception of micro:bit and ESP8266. Its API needs two separate groups of
four consecutive logical GPIO pins.

The keypad gallery program scans every 100 ms. Click a key to see its
row-major code in the console, and release it to see 0. For custom
projects, use a stable reading across multiple scans when contact bounce
matters. The simulation keypad model represents one pressed key at a
time.

The TMP36 example passes the board's MCP3008 reference in millivolts.
On the Uno, the 5 V reference yields 747 mV at the fixture's 25 °C
setting. The 10-bit ADC rounds the measurement, which explains the
difference from the nominal 750 mV. Change **Bench temperature** to see
the output follow the environment when the part has no temperature
override.

The hosted examples use CrispWright's wired Circuit runtime. Uno R3 and
classic Nano also have native ATmega328P examples in all five languages.
[AVR pin maps, build commands, and replay](atmega328p-gpio-peripherals.md)

Pico also has native RP2040 examples in all five languages, using a 3.3 V
MCP3008 reference. [Pico pin map, UF2 builds, and replay](pico-gpio-peripherals.md)

STM32F030 and STM32G030 have native examples in all five languages. The
keypad uses a separate fixture from the shift registers, digit, and TMP36.
[STM32 pin maps, flash images, and replay](stm32-gpio-peripherals.md)

The micro:bit V2 breakout also has native firmware for the five devices in
all five languages. [micro:bit pin maps, API calls and simulator replay](microbit-v2-gpio-peripherals.md)

STC89, Z80/CP/M, and 65C02/W65C22 also have native firmware for the
five devices in all five languages.
[STC89 wiring and build](stc89-gpio-peripherals.md) ·
[Z80 wiring and build](z80-gpio-peripherals.md) ·
[65C02/W65C22 wiring and build](w65c22-gpio-peripherals.md)

## Replay

The browser suite runs each device check, each gallery program, and the
five quick starts per device on the authored Uno. It also checks the
reseated fixtures in each language on the other offered boards. Assertions
read the 595 latch and LED branch current, check 165 bit order, compare all
16 segment glyphs, observe high-impedance keypad rows and key release,
and measure MCP3008 input and reference while changing the TMP36 from
25 °C to −10 °C.

Run the suite from CrispWright with the SDK checkout and Chromium available.
The script uses the installed simulator packages and the offline compilers.
[Fixture and replay code](https://github.com/CrispStrobe/crispwright/blob/main/scripts/verify-crisplib-circuit.mjs)

```bash
CRISPLIB_SDK_DIR=/path/to/CrispLib \
CRISPLIB_CHECK_EXAMPLE_SOURCE=1 CRISPLIB_CHECK_API_DOCS=1 \
CRISPLIB_RESEAT=arduino-nano,pico,microbit,stm32f030,stc89c52rc,arduino-mega,esp8266 \
node --test --test-concurrency=1 \
  --test-name-pattern='74hc595|74hc165|seven-segment|keypad-4x4|tmp36' \
  scripts/verify-crisplib-circuit.mjs
```

## Datasheets

- TI specifies the independent shift and storage clocks for the 74HC595, and the active-low load and first-out QH stage for the 74HC165. [SN74HC595](https://www.ti.com/lit/ds/symlink/sn74hc595.pdf) · [SN74HC165](https://www.ti.com/lit/ds/symlink/sn74hc165.pdf)
- The TMP36 uses a 500 mV zero-degree offset and 10 mV/°C slope. One MCP3008 LSB is VREF ÷ 1024. [Analog Devices TMP36](https://www.analog.com/en/products/tmp36.html) · [Microchip MCP3008](https://www.microchip.com/en-us/product/mcp3008)
