# Five I²C devices in hosted Circuit

The hosted Circuit simulator ran every combination of five devices, five
languages, and ten controller profiles. All 250 runs passed. Each device
also passed its gallery program in all five languages on Uno, for 25 more
runs. The harness compiles or interprets the program, drives the I²C pins
on the selected board, checks the result, and verifies that the board
clock lease was released.

| Device | What the program verified |
| --- | --- |
| [DS1307](../docs/circuit-api/ds1307.md) | The clock accepted 29 February 2024, returned the same date, and cleared the halt bit. |
| [MCP23017](../docs/circuit-api/mcp23017.md) | Port A returned 3 with GPA0 driven high and 2 after GPA0 went low. GPA1 stayed high through its pull-up. |
| [DS1621](../docs/circuit-api/ds1621.md) | A sample at −10.5 °C returned −21 half-degrees after conversion. |
| [ADXL345](../docs/circuit-api/adxl345.md) | The three signed readings were 64, −128 and 256 counts. |
| [SHT3x](../docs/circuit-api/sht3x.md) | The SHT31 fixture returned −1050 hundredths of °C and 5000 hundredths of %RH from the same measurement. |

A final replay on the seated Uno circuits passed another 100 checks. It
ran each device test and each gallery program again, checked that Stop
released the simulated pins and clock during an active transfer, and compiled
and ran all 25 quick starts from the published device pages.

The five languages were ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol and
ACK Pascal. The controller profiles were Uno R3, classic Nano, Mega,
RP2040 Pico, ESP8266, micro:bit breakout, STM32F030F4, STM32G030C6,
ATtiny88 and STC89C52RC. The board engine revision was
`d82c923648e3868ac39ef76eccc912b3d518fa73`.

The portable fixture checks command bytes, address handling, a halted
clock, conversion readiness, signed values, and a bad SHT3x checksum.
The breadboard layouts preserve the authored connections on each board
after seating, save and reopen. Physical boards and native firmware
execution have no qualification entry for these devices.

## Replay

From the CrispWright checkout containing the five gallery examples, run the
hosted qualification harness with the packaged SDK checkout and Chromium.

```sh
CRISPLIB_SDK_DIR=/path/to/CrispLib \
CRISPLIB_CHECK_EXTENDED_I2C=1 \
node --test --test-name-pattern '^extended I2C ' scripts/verify-crisplib-circuit.mjs
```

Set `CRISPLIB_EXTENDED_I2C_TARGET=arduino-uno` for the Uno-only replay.
Set `CRISP_BASIC_PLAYWRIGHT` to an installed Playwright package and
`PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH` to the shared Chromium executable
when the environment uses a separate browser installation.
