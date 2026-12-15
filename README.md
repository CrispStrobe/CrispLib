# CrispLib

**A portable, permissively licensed library SDK for multiple programming languages — from retrocomputers and microcontrollers to desktop and WebAssembly.**

CrispLib combines two complementary stacks in one project:

- **C libraries:** a strict C89-compatible core, richer C99/C11 providers, and a stable, C89-compatible public API with target-specific ABI adapters.
- **Pascal libraries:** genuine native procedural Pascal algorithms and modules, initially targeting classical Pascal and ACK, with optional C bindings and a path toward richer Pascal dialects.

The goal is to share mathematics, data structures, checksums, text and data formats, graphics, I/O and hardware drivers across C, Pascal, Cowgol, BBC BASIC, Logo, Modula-2 and other compatible languages. Small modules, explicit resource budgets and optional providers keep the SDK useful on memory-constrained machines without limiting larger applications.

CrispLib is designed to work with [ACK](https://github.com/CrispStrobe/ack), [Cowgol](https://github.com/CrispStrobe/cowgol), [CrispBASIC](https://github.com/CrispStrobe/crispbasic), [CrispLogo](https://github.com/CrispStrobe/CrispLogo) and [Brickwright](https://github.com/CrispStrobe/brickwright). Intended routes include native applications, ACK EM, application Wasm, embedded firmware and simulated devices. Compatibility will be qualified separately for each language, target, ABI and runtime.

## Status

The modules in the [SDK catalog](abi/modules) cover C, Pascal, Modula-2, ACK BASIC, Cowgol, CrispBASIC, CrispLogo and Brickwright’s JavaScript and Python consoles.

| Module | Example | Where to start |
| --- | --- | --- |
| CRC-16/CCITT-FALSE | The ASCII bytes of `123456789` produce `0x29b1`. The C API supports both streaming and bounded buffers. | [CRC-16 API](docs/crc16.md) |
| Signed 16-bit lower-bound search | In `[-9, -2, -2, 7]`, searching for `-2` returns position 1 and a hit. Searching for `3` returns position 3 and a miss. Positions start at zero. | [Search API and frontend examples](docs/search.md) |
| Signed 16-bit range sort | Sorting indices `[1, 5)` in `[90, 4, -2, 4, 1, -90]` gives `[90, -2, 1, 4, 4, -90]`. | [Sort API and resource costs](docs/sort.md) |
| Explicit-state pseudorandom generator | Starting at 1 yields 171, 29241, 5826 and 27638. The caller can save and restore any position in the 30,268-state cycle. | [PRNG API and all nine language calls](docs/prng.md) |
| Gregorian month length and date validation | For civil years 1–9999, get a month’s length or check a date. The predicate returns 0 for 1900-02-29 and 1 for 2000-02-29. | [Calendar API in all nine consumers](docs/calendar.md) |
| Hexadecimal byte decoding | Decode `00aFff` into three bytes (0, 175 and 255) in caller-owned storage. Malformed text or insufficient capacity preserves the destination. | [Hex API and calls in all nine consumers](docs/hex.md) |
| Integer ceiling division | A 32,767-byte payload needs 256 blocks of 128 bytes, which fill 16 batches of 16. | [Calls in all nine consumers](docs/ceildiv.md) · [Execution and size measurements](reports/2026-12-05/ceildiv.md) |
| Integer square root | 32,760 gives 180. The next integer, 32,761, gives 181. | [All nine calls](docs/isqrt.md) · [Executed routes and size measurements](reports/2026-12-05/isqrt.md) |
| Greatest common divisor | `gcd(84,30)` gives 6. `gcd(0,32767)` gives 32767. | [GCD calls in all nine consumers](docs/gcd.md) |
| Lowercase hexadecimal encoding | Encode the bytes 0, 128 and 255 as `0080ff`, including in place. | [Encoder and language calls](docs/hex_encode.md) · [Target measurements](reports/2026-12-05/hex_encode.md) |
| Bounded JSON tokenization (jsmn) | In `{"names":["Ada"]}`, token 3 covers bytes 11 through 13. Slicing the source at offsets 11 and 14 yields `Ada`. | [Contract, all nine APIs and memory limits](docs/json.md) |
| Bounded INI lookup (inih) | Read `color` from section `ui` in `[ui]
color=blue`. An exact four-byte destination receives `blue`. | [API, limits and all nine language calls](docs/ini.md) |
| Signed Q8.8 multiplication | Multiply raw 384 (1.5) by −512 (−2) to get −768 (−3). Half steps round away from zero and overflow saturates. | [Q8.8 API, examples and language calls](docs/q8.md) |
| Streaming CRC-8/SMBUS | Start at 0 and feed the bytes of `123456789` to get 244 (`0xf4`). | [Byte-step API in all nine languages](docs/crc8.md) |
| 16-bit population count | The octets 41 and 177 of CRC-16 `0x29b1` contain seven set bits. The two-octet API works with signed 16-bit integers. | [API and all nine calls](docs/popcount16.md) · [Execution and size measurements](reports/2026-12-05/popcount16.md) |
| Strict Base64 decoding | Decode `AP+A` into the bytes 0, 255 and 128. A noncanonical tail such as `Zh==` leaves the destination untouched. | [Base64 API and consumer limits](docs/base64.md) |
| Canonical Base64 encoding | Encode the bytes 0 and 255 into `AP8=`. Applications can expand a buffer in place and link the encoder independently. | [Encoder, language calls and limits](docs/base64_encode.md) |
| Packed BCD byte decoding | The clock bytes `0x23` and `0x59` decode to 23 and 59. Either invalid digit or an out-of-range input returns −1. | [All nine calls](docs/bcd_decode.md) · [Executed targets and costs](reports/2026-12-05/bcd_decode.md) |

The C providers compile as C89. Every module except JSON and INI has an independent Pascal implementation, including Q8.8 multiplication on 16-bit targets. For JSON and INI, Pascal calls the same C provider as the other frontends. The opt-in BASIC browser packages link the selected Base64, Q8.8, JSON and INI providers into the interpreter. Brickwright’s JavaScript and Skulpt workers load the C providers as freestanding Wasm and run offline.

| Consumer | CRC-16 | Signed search | Signed sort |
| --- | --- | --- | --- |
| ACK Pascal, Modula-2 and BASIC | [Programs and target matrix](docs/ack-crc16.md) | [Calling conventions and measured images](docs/ack-search.md) | [Writable arrays and standalone Pascal](docs/sort-ack-cowgol.md) |
| Cowgol | [Cgen and EM bindings](docs/cowgol.md) | [Array and slice examples](docs/search-cowgol.md) | [Mutable buffers and slices](docs/sort-ack-cowgol.md#cowgol) |
| CrispBASIC and CrispLogo | [Compiler and interpreter adapters](docs/basic-logo.md) | [Array and reader interfaces, CP/M limits](docs/search-basic-logo.md) | [Array and list routines](docs/sort-basic-logo.md) |
| Brickwright JavaScript and Python | [Offline worker SDK](docs/brickwright.md) | [Arguments, results and memory budget](docs/search.md#browser-memory-and-cost) | [Sorting in place](docs/brickwright.md#sorting-in-place) |

The [catalog](abi/modules) identifies one executable fixture and replay per module and consumer. CI compares their source hashes with records written by the replays. The JSON and INI records fingerprint the upstream source, notice, portability edit, vectors and frontend adapters. The [INI qualification report](reports/2026-12-05/ini.md) records execution routes, downstream revisions, linked image costs and measured application stack. The [Q8.8 qualification report](reports/2026-12-05/q8.md) includes the exhaustive C oracle, the independent Pascal checks and the eight-module consumer replays. The [Base64 qualification report](reports/2026-12-05/base64.md) covers all nine consumers, canonical padding and the measured cost on retro targets. The [encoder report](reports/2026-12-05/base64_encode.md) gives the ten-module results, host oracle, 16-bit overflow check and archive measurements. The [CRC-8 report](reports/2026-12-05/crc8.md) records exhaustive C and Pascal results, all nine consumer replays and retro target costs. The [calendar report](reports/2026-12-05/calendar.md) records the civil-year contract, nine consumer replays and measured link costs. The [GCD report](reports/2026-12-05/gcd.md) records the consumer revisions and linked size measurements. The [development plan](PLAN.md) tracks the next increment.

### Planned NES and Amiga providers

The [provider tasks in PLAN](PLAN.md#nes-and-amiga-native-compilation--14-december-2026) and [shared roadmap](https://github.com/CrispStrobe/brickwright/blob/main/docs/NES-AMIGA-ROADMAP.md) scope compact NROM tile/sprite/input/APU and Amiga OCS bitplane/blitter/Paula/input services. These are proposed target-specific providers with independent ABI, resource and actual guest execution gates, not cataloged support. Shared C89/C99 and language bindings remain separate from language/game semantics and SDL host providers.

## Circuit peripheral libraries

Choose **Circuit → Examples** in Brickwright, search for your part, and
choose a board and language. The device pages below describe the named
functions, arguments, values, and examples for ACK EM BASIC, CrispBASIC,
CrispLogo, Cowgol, and ACK Pascal. They also link to the available native
firmware. Start with the [Circuit API setup guide](docs/circuit-api/README.md).
It covers named functions in board firmware and
[exporting and returning a rebuilt CrispBASIC image to the wired circuit](docs/circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit).

| Library | Qualified behavior |
| --- | --- |
| [Button and GPIO](docs/circuit-api/gpio.md) | Digital input and output, active-low button debounce, measured LED current |
| [LED PWM](docs/circuit-api/led-pwm.md) | Finite pulse trains with whole-millisecond timing, including 0% and 100% duty |
| [L293D motor channel](docs/circuit-api/l293d.md) | Forward, reverse, coast, and brake, with enable low during direction changes |
| [PCF8574 GPIO expander](docs/circuit-api/pcf8574.md) | Port latch writes, pin reads, and address straps |
| [HD44780 character LCD](docs/circuit-api/hd44780.md) | Initialize, clear, position the cursor, and write whole strings to 16×2 and native 20×4 displays |
| [DS3231 real-time clock](docs/circuit-api/ds3231.md) | Read a time snapshot, adjust fields, inspect oscillator status, and read signed temperature |
| [MCP4725 DAC](docs/circuit-api/mcp4725.md) | Write and read back a volatile 12-bit code and measure the analog output |
| [AT24C02 EEPROM](docs/circuit-api/at24c02.md) | Random byte reads, byte writes across the address range, and hardware write protect |
| [MAX7219 LED matrix](docs/circuit-api/max7219.md) | Set intensity and scan range, write all eight rows, and select shutdown or display test |
| [MCP3008 ADC](docs/circuit-api/mcp3008.md) | Read single-ended and pseudo-differential inputs as 10-bit codes |
| [BH1750 ambient light sensor](docs/circuit-api/bh1750.md) | Continuous high-resolution sampling, address strap, whole-lux conversion |
| [AS5600 angle sensor](docs/circuit-api/as5600.md) | Raw and filtered angle registers, magnet status, AGC, and magnitude |
| [SSD1306 OLED](docs/circuit-api/ssd1306.md) | Initialize a 128×64 I²C display and write bounded page spans or draw and show a buffered frame |
| [SH1106 OLED](docs/circuit-api/sh1106.md) | Display whole strings using buffered drawing or page-aligned STC89 text, with a configurable visible column offset |
| [BMP280 environmental sensor](docs/circuit-api/bmp280.md) | Trim-based temperature and pressure compensation, including subzero temperature |
| [RC servo](docs/circuit-api/servo.md) | Bounded 20 ms frames, measured 1 ms and 2 ms high times, and simulated shaft travel on ten board choices |
| [TCS34725 color sensor](docs/circuit-api/tcs34725.md) | Clear, red, green, and blue counts from one burst |
| [INA219 shunt and bus monitor](docs/circuit-api/ina219.md) | Signed shunt voltage code and bus-voltage register |
| [MPU6050 motion sensor](docs/circuit-api/mpu6050.md) | A single burst for acceleration, temperature, and gyro |
| [VEML7700 ambient light sensor](docs/circuit-api/veml7700.md) | ALS and white counts at fixed gain and integration |
| [SGP30 raw gas signals](docs/circuit-api/sgp30.md) | Timed raw acquisition and both CRC checks |
| [74HC595 output shift register](docs/circuit-api/74hc595.md) | Latch eight output bits together |
| [74HC165 input shift register](docs/circuit-api/74hc165.md) | Capture and read eight input bits |
| [Seven-segment display](docs/circuit-api/seven-segment.md) | Draw one hexadecimal digit or clear it |
| [4×4 matrix keypad](docs/circuit-api/keypad-4x4.md) | Scan a passive matrix and return a row-major key number |
| [TMP36 temperature sensor](docs/circuit-api/tmp36.md) | Read output millivolts through an MCP3008 with an explicit reference |

The [quick-start results](docs/circuit-api/README.md#tested-quick-starts)
show what each of the 25 device-page programs produces on the wired Uno R3
simulator in all five languages. The [SH1106 replay](docs/stm32-sh1106.md#build-and-verification)
covers native STM32F030 and STM32G030 firmware. The [native Uno and Nano
guide](docs/atmega328p-gpio-peripherals.md) covers the shift registers,
seven-segment digit, keypad, and TMP36 in all five languages. The [native
Pico guide](docs/pico-gpio-peripherals.md) covers the same parts with 3.3 V
wiring and five RP2040 UF2 builds. The [native STM32
guide](docs/stm32-gpio-peripherals.md) covers the same five devices across
two fixtures on both the STM32F030 and STM32G030. The [micro:bit V2
guide](docs/microbit-v2-gpio-peripherals.md) covers those parts and the keypad
API for nonconsecutive GPIOs. The [STC89 guide](docs/stc89-gpio-peripherals.md),
[Z80/CP/M guide](docs/z80-gpio-peripherals.md), and
[65C02/W65C22 guide](docs/w65c22-gpio-peripherals.md) cover the five parts
on their native wired fixtures. See the [platform coverage
guide](docs/circuit-platforms.md) for the other qualified combinations.

The [STC89 I²C guide](docs/stc89-i2c-peripherals.md) covers native
PCF8574, HD44780 16×2, DS3231, MCP4725, and AT24C02 firmware in all
five languages. Each device has its own fixture and fits in 8 KiB.

The [STC89 sensor guide](docs/stc89-sensor-snapshots.md) covers native
TCS34725, INA219, MPU6050, VEML7700, and SGP30 firmware. Each sensor
has a Circuit gallery example in all five languages.

The [STC89 SPI and I²C guide](docs/stc89-spi-peripherals.md) covers native
MAX7219, MCP3008, BH1750, AS5600, and SSD1306 page output in all five
languages. Choose STC89 on the corresponding device card.

The [native display, BMP280, and servo guide](docs/native-display-sensor-servo.md)
covers the five peripherals on Uno R3, classic Nano, micro:bit V2, Pico,
Pico 2, STM32F030, STM32G030, and STC89C52RC. Open the device card and
choose a board and any of the five languages. The HD44780 20×4, SSD1306
text, and SH1106 text cards also support Z80/CP/M and 6502 Breadboard.
The STC89 LCD supports all four rows. Its OLED drivers write page-aligned
text directly to the display.

The named L293D operations run on the wired Z80/CP/M latch and 65C02
W65C22 boards in all five languages. In Brickwright **Circuit → Examples**,
open **CrispLib L293D motor** and choose the chip and language. The same
card offers native Uno R3, classic Nano, Pico, micro:bit V2, STM32F030,
STM32G030, and STC89C52RC firmware.
[L293D functions and examples](docs/circuit-api/l293d.md) · [micro:bit V2 wiring and builds](docs/microbit-v2-circuit.md)

ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, and ACK Pascal pass native STC89C52RC
GPIO, button, LED, and L293D replays. [STC89 wiring, builds, and memory use](docs/stc89-circuit.md)

Pico 2 offers three additional cards in all five languages. The 5 V I²C
bench uses a level shifter for PCF8574, HD44780, DS3231, MCP4725, and
AT24C02. The mixed bench covers MAX7219, MCP3008, BH1750, AS5600, and
SSD1306. The third card reads TCS34725, INA219, MPU6050, VEML7700, and
SGP30 on one I²C bus.
[5 V I²C wiring and builds](docs/pico-i2c.md) ·
[Mixed SPI and I²C](docs/pico-spi-sensors.md) ·
[I²C sensor snapshots](docs/i2c-sensor-snapshots.md#use-the-examples)

PCF8574, HD44780 16×2, DS3231, MCP4725, and AT24C02 also have
individual cards for Pico and Pico 2 in the Brickwright qualification branch.
Each card uses its named library API in all five languages and has a matching
CrispBASIC firmware ZIP recipe. [Brickwright qualification branch](https://github.com/CrispStrobe/brickwright/tree/feat/crisplib-pico2-dedicated-i2c)
[Pico device cards, source, and replay commands](docs/pico-i2c-device-cards.md)

TCS34725, INA219, MPU6050, VEML7700, and SGP30 also have individual
Pico and Pico 2 cards in all five languages. [Pico sensor wiring, source, and replay commands](docs/pico-i2c-sensor-cards.md)

MAX7219, MCP3008, BH1750, AS5600, and SSD1306 page mode also have individual
Pico and Pico 2 cards in all five languages. [SPI and I²C device wiring, source, and replay commands](docs/pico-spi-device-cards.md)

74HC595, 74HC165, the seven-segment digit, TMP36, and the 4×4 keypad have
individual Pico and Pico 2 cards in all five languages.
[Pico GPIO device wiring, source, and replay commands](docs/pico-gpio-device-cards.md)
The same five device cards also offer Uno R3 and classic Nano.
[Uno and Nano GPIO device wiring, source, and replay commands](docs/avr-gpio-device-cards.md)

The 74HC595, 74HC165, seven-segment digit, and TMP36 cards also offer STM32F030,
STM32G030, and micro:bit V2 in all five languages.
[STM32 and micro:bit GPIO wiring, source, and replay commands](docs/stm32-microbit-gpio-device-cards.md)

The four cards also offer STC89C52RC, Z80/CP/M, and 65C02/W65C22 in all five
languages. [Retro GPIO wiring, source, and replay commands](docs/retro-gpio-device-cards.md)

Pico and Pico 2 also have standalone raw button, digital LED, debounced
button, LED PWM, and PWM stop examples in all five languages.
[Pico basic GPIO wiring, source, and replay commands](docs/pico-basic-gpio-cards.md)

The five basic GPIO cards also offer STM32F030, STM32G030, Uno R3, and classic Nano.
[Uno and Nano button, LED, and PWM wiring, source, and replay commands](docs/avr-basic-gpio-cards.md)
[STM32 basic GPIO wiring, source, and replay commands](docs/stm32-basic-gpio-cards.md)
The same cards offer micro:bit V2 in all five languages.
[Micro:bit V2 button, LED, and PWM wiring, source, and replay commands](docs/microbit-basic-gpio-cards.md)
The same cards offer 65C02 with W65C22 in all five languages.
[65C02 button, LED, and PWM wiring, source, and replay commands](docs/w65c22-basic-gpio-cards.md)
The same cards offer Z80/CP/M in all five languages.
[Z80 button, LED, and PWM wiring, source, and replay commands](docs/z80-basic-gpio-cards.md)
The same cards offer STC89C52RC in all five languages.
[STC89 button, LED, and PWM wiring, source, and replay commands](docs/stc89-basic-gpio-cards.md)

The same five 5 V I²C devices run as native ATmega328P firmware on Uno R3
and classic Nano in all five languages.
Each also has a standalone card and an editable CrispBASIC firmware profile
for both boards. [Uno and Nano device wiring, source, and replay commands](docs/avr-i2c-device-cards.md)

TCS34725, INA219, MPU6050, VEML7700, and SGP30 also have standalone Uno R3
and classic Nano cards in all five languages. [Uno and Nano sensor wiring, source, and replay commands](docs/avr-i2c-sensor-cards.md)

MAX7219, MCP3008, BH1750, AS5600, and SSD1306 page mode also have standalone
Uno R3 and classic Nano cards in all five languages. [Uno and Nano SPI and I²C device wiring, source, and replay commands](docs/avr-spi-device-cards.md)

PCF8574, HD44780 16×2, DS3231, MCP4725, and AT24C02 have standalone
STM32F030 and STM32G030 cards in all five languages. [STM32 device wiring, source, and replay commands](docs/stm32-i2c-device-cards.md)

PCF8574, HD44780 16×2, DS3231, MCP4725, and AT24C02 have standalone
micro:bit V2 cards in all five languages. [micro:bit V2 wiring, source, and replay commands](docs/microbit-v2-i2c-device-cards.md)

TCS34725, INA219, MPU6050, VEML7700, and SGP30 also have standalone
micro:bit V2 sensor cards and editable CrispBASIC projects. All five
languages run on the wired simulator. [micro:bit V2 sensor wiring, source, and replay commands](docs/microbit-v2-i2c-sensor-cards.md)

MAX7219, MCP3008, BH1750, AS5600, and SSD1306 page mode also have
standalone micro:bit V2 cards and editable CrispBASIC projects. All five
languages run on the wired simulator. [micro:bit V2 SPI and I²C wiring, source, and replay commands](docs/microbit-v2-spi-device-cards.md)

MAX7219, MCP3008, BH1750, AS5600, and SSD1306 page mode have standalone
STM32F030 and STM32G030 cards and editable CrispBASIC projects. All five
languages run on the wired simulator. [STM32 SPI and I²C wiring, source, and replay commands](docs/stm32-spi-device-cards.md)

PCF8574, HD44780 16×2, DS3231, MCP4725, and AT24C02 have standalone
Z80/CP/M cards in all five languages and editable CrispBASIC projects.
[Z80 wiring, named APIs, source, and replay commands](docs/z80-i2c-device-cards.md)

TCS34725, INA219, MPU6050, VEML7700, and SGP30 also have standalone
Z80/CP/M cards in all five languages and editable CrispBASIC projects.
[Z80 sensor wiring, named APIs, source, and replay commands](docs/z80-i2c-sensor-cards.md)

MAX7219, MCP3008, BH1750, AS5600, and SSD1306 page mode also have
standalone Z80/CP/M cards in all five languages and editable CrispBASIC
projects. [Z80 SPI and I²C wiring, named APIs, source, and replay commands](docs/z80-spi-device-cards.md)

PCF8574, HD44780 16×2, DS3231, MCP4725, and AT24C02 have standalone
65C02/W65C22 cards in all five languages and editable CrispBASIC projects.
[65C02 wiring, named APIs, source, and replay commands](docs/w65c22-i2c-device-cards.md)

TCS34725, INA219, MPU6050, VEML7700, and SGP30 also have standalone
65C02/W65C22 cards in all five languages and editable CrispBASIC projects.
[65C02 sensor wiring, named APIs, source, and replay commands](docs/w65c22-i2c-sensor-cards.md)

MAX7219, MCP3008, BH1750, AS5600, and SSD1306 page mode also have
standalone 65C02/W65C22 cards in all five languages and editable CrispBASIC
projects. [65C02 SPI and I²C wiring, named APIs, source, and replay commands](docs/w65c22-spi-device-cards.md)

INA219, MPU6050, VEML7700, SGP30, and BH1750 also have standalone STM32F030
and STM32G030 cards in all five languages. [STM32 sensor wiring, source, and replay commands](docs/stm32-i2c-sensor-cards.md)
[AVR I²C wiring, sources, and replay](docs/atmega328p-i2c-peripherals.md)

The **GPIO and motor timing**, **L293D motor control**, and **Shift
registers, display, and analog input** cards offer **Pico** and **Pico 2**
in all five languages. The timing bench checks a debounced button, a
digital LED and PWM, and the L293D drive, brake, and coast sequence.
[GPIO and PWM](docs/pico-gpio-motor.md) · [L293D](docs/pico-l293d.md) ·
[Shift registers, keypad, display, and TMP36](docs/pico-gpio-peripherals.md)

The 1 MHz W65C02 and W65C22 replay qualifies native GPIO, push-button
debounce, a digital LED, LED PWM, and L293D motor control in all five
languages across the Eater and G-Pascal memory maps.
[65C02 wiring, API, source, and ROM builds](docs/w65c22-gpio-motor.md)

The W65C22 I²C provider adds native access to PCF8574, HD44780,
DS3231, MCP4725, and AT24C02. The guide links the five language
examples and the Brickwright wire-level replay.
[65C02 I²C wiring, APIs, source, and ROM builds](docs/w65c22-i2c.md)

The TCS34725, INA219, MPU6050, VEML7700, and SGP30 expose raw sensor
snapshots to all five consumers. Their guide includes the native Pico
firmware, Uno Circuit examples, field units, and source locations.
Native W65C22 transfers meet the VEML7700's 10 kHz minimum in the
wired Brickwright simulator on both the Eater and G-Pascal maps.
[Raw I²C sensor snapshots](docs/i2c-sensor-snapshots.md) ·
[Native W65C22 sensor ROMs](docs/i2c-sensor-snapshots.md#native-w65c22-sensor-roms)

Native W65C22 ROMs drive MAX7219 and MCP3008 over SPI alongside
BH1750, AS5600, and SSD1306 over I²C in all five languages.
[W65C22 SPI and I²C wiring, APIs, source, and ROM builds](docs/w65c22-spi-sensors.md)

Uno R3 and classic Nano also run these five devices as native ATmega328P
firmware in all five consumers.
[Uno and Nano wiring, source, and builds](docs/atmega328p-spi-sensors.md) ·
[Board-by-board support](docs/circuit-platforms.md#where-max7219-mcp3008-bh1750-as5600-and-ssd1306-run)

The Z80/CP/M port runs the same five SPI and I²C peripherals in native
programs from all five languages. In **Circuit → Examples**, open
**CrispLib SPI and I²C peripherals** and choose **Z80**.
[Z80 port wiring, sources, and simulator replay](docs/z80-spi-sensors.md)

The Z80/CP/M latch board also runs PCF8574 GPIO, HD44780 16×2 text,
DS3231 clock, MCP4725 DAC, and AT24C02 EEPROM in all five languages.
[Z80 5 V I²C wiring, named APIs, and build commands](docs/z80-i2c-peripherals.md)

STM32F030F4 runs the five devices as native Cortex-M0 firmware from all five
languages in the wired simulator. Choose **STM32F030** on the same
**CrispLib SPI and I²C peripherals** card.
[STM32F030 wiring, source, API, and firmware builds](docs/stm32f030-spi-sensors.md)

The STM32F030 GPIO bench also runs native button debounce, a digital LED
and LED PWM, L293D motor control, and servo pulses in all five languages.
[STM32F030 GPIO, motor, and servo guide](docs/stm32f030-gpio-motor.md)

The STM32F030 and STM32G030 have dedicated L293D examples with a handle-based
API in all five languages.
[STM32 L293D wiring, named API, and examples](docs/stm32-l293d.md)

The STM32G030C6 profile also runs both SPI and GPIO benches from all five consumers.
[STM32G030 wiring, language examples, and firmware builds](docs/stm32g030-circuit.md)

The STM32F030 and STM32G030 I²C benches run the HD44780, PCF8574, DS3231,
MCP4725, and AT24C02 in all five native languages.
[STM32 I²C wiring, LCD API, and language examples](docs/stm32-i2c-peripherals.md)

The native 20×4 LCD examples use begin, clear, cursor positioning, and
whole-string output on STM32F030 and STM32G030 in all five languages.
[20×4 LCD setup, API, and examples](docs/stm32-lcd20.md)
The same 20×4 interface runs on Pico with an I²C level shifter.
[Pico 20×4 wiring, builds, and programs](docs/pico-lcd20.md)

The STM32 SSD1306 examples use buffered fill, positioned text, and show in
all five languages.
[SSD1306 OLED setup, API, and examples](docs/stm32-ssd1306.md)

The STM32 SH1106 examples use the same drawing operations with a configurable
RAM column offset.
[SH1106 OLED setup, API, and examples](docs/stm32-sh1106.md)

The STM32F030 and STM32G030 also have native examples in all five
languages for TCS34725, INA219, MPU6050, VEML7700, and SGP30.
[STM32 sensor wiring, API, and example sources](docs/i2c-sensor-snapshots.md#native-stm32-sensor-firmware)
The same five sensors run in native simulator firmware on Uno R3 and classic Nano
in all five languages. [AVR sensor wiring, named APIs, and examples](docs/atmega328p-sensor-snapshots.md)
The micro:bit V2 sensor fixture has passed simulator qualification with the
published LabWired engine and GPIO bridge now pinned on Brickwright main.
[Combined hosted build](https://github.com/CrispStrobe/brickwright/actions/runs/49027466263)
[micro:bit V2 wiring, named APIs, and firmware](docs/microbit-v2-sensor-snapshots.md)

The micro:bit V2 also runs the PCF8574, HD44780, DS3231, MCP4725,
and AT24C02 in all five languages through a bidirectional 3.3 V to
5 V level shifter in the wired simulator.
[Wiring, device APIs, and qualification](docs/microbit-v2-i2c-peripherals.md)

The micro:bit V2 mixed-bus example runs the MAX7219, MCP3008, BH1750,
AS5600, and SSD1306 in all five firmware languages. It uses the edge
connector’s SPI pins and a separate 3.3 V I²C bus.
The five examples are on Brickwright main. All 35 wired simulator cases
pass on LabWired `71be0f25`. Local Chromium also passed all 25 native
micro:bit V2 Circuit cards, covering button and LED, L293D, 5 V I²C,
sensor snapshots, and mixed SPI/I²C. Hosted gallery verification is pending.
[Brickwright gallery results](https://github.com/CrispStrobe/brickwright/blob/main/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#native-microbit-v2-gallery-replay)
[Wiring, named device APIs, and firmware](docs/microbit-v2-spi-sensors.md) ·
[Hosted verification checklist](PLAN.md#qualify-the-mixed-spi-and-i²c-fixture-on-microbit-v2)

The Z80/CP/M latch board also runs these five sensors as native programs in
all five languages. [Z80 sensor wiring, named APIs, and builds](docs/z80-sensor-snapshots.md)

The native Pico BMP280 and servo example uses fixed-point sensor
compensation and timed GPIO pulses in all five firmware consumers.
[Pico BMP280 and servo wiring, API, and examples](docs/pico-bmp-servo.md)

[Named peripheral APIs and the TCS34725 quick start](docs/peripheral-apis.md) ·
[API examples for every peripheral](docs/circuit-api-examples.md) ·
[Platform and hardware-adapter coverage](docs/circuit-platforms.md) ·
[Qualification matrix and remaining device work](PLAN.md#circuit-peripherals-for-the-five-language-consumers)

### Editable Pascal checksum on ACK EM44

Build the [standalone Pascal package](reports/2026-12-05/pascal-em44-package.md) with `python3 tools/build-pascal-crc.py standalone.zip`, or build the [C89 provider package](reports/2026-12-05/pascal-em44-c89-package.md) with `python3 tools/build-pascal-crc.py --provider c89 linked.zip`. Both archives include an editable `checksum.p` and a map back to the supplier sources. The second archive also contains the C implementation, Pascal calling adapter and compiler request. Both print `10673` for `123456789` and `14736` after changing the final digit to `8`. Brickwright's [standalone editor integration](https://github.com/CrispStrobe/brickwright/pull/2318) uses the first package. The [C89 editor integration](https://github.com/CrispStrobe/brickwright/pull/2322) uses the second package when the installed ACK compiler advertises EM44 Pascal C provider v1.

List the qualified Pascal routes in stable ID order with `python3 tools/pascal_routes.py`. The [supplier index](abi/pascal-routes.json) identifies the native compiler, both execution hosts and the expected image for each provider. Verify a fresh native build against the index and replay it on both interpreters with `python3 tests/pascal/test-em44-package.py --ack "$ACKDIR" --em-package "$CRISP_EM_PACKAGE"`.

## Licensing

Original CrispLib code is [MIT-licensed](LICENSE). The [CrispBASIC patch](bindings/basic/LICENSE.frontend) retains its BSD-3-Clause notice and the [CrispLogo patch](bindings/logo/LICENSE.frontend) retains its MIT notice. The JSON provider includes jsmn under its upstream MIT license. The INI provider includes inih r63 under BSD-3-Clause. The [source inventory](licenses/README.md) records the original and shipped hashes and the required notice. No copyleft or non-commercial dependencies in production distributions; external development/reference tools are assessed separately. See the licensing and provenance policy in the plan.

This is the new CrispLib project, separate from the former repository now named [CrispLibCat](https://github.com/CrispStrobe/CrispLibCat).
