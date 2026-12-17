# Seven-segment display via 74HC595

Display one hexadecimal digit on a common-cathode LED display.

## How it works

Each segment is a separate LED. The 74HC595 holds the segment pattern between writes, so one mask displays a digit without a refresh loop.

## How to use it

Wire the shift register as in the 74HC595 example. Connect QA through QG to segments A through G, each through its own resistor, and common cathode to ground. Leave the decimal point disconnected or connect it to QH through a resistor.

Connect the common cathode to ground and use a resistor for each segment. Display digit 0, then 10 for A. If the letter is distorted, verify the segment-to-output order.

[Set up the Circuit library](README.md) · [Platform coverage](../circuit-platforms.md)

## Quick start

Choose your language. A negative return is an error. Read functions return the reading directly.

<details>
<summary>ACK EM BASIC</summary>

```basic
10 SERIALDATA%=11: SHIFTCLOCK%=13: LATCHPIN%=10: DIGIT%=10
20 CALL clbsegment595digit(SERIALDATA%, SHIFTCLOCK%, LATCHPIN%, DIGIT%, RESULT%)
30 IF RESULT% < 0 THEN 9000
40 MILLISECONDS%=600
50 CALL clbdelayms(MILLISECONDS%, RESULT%)
60 IF RESULT% < 0 THEN 9000
70 SERIALDATA%=11: SHIFTCLOCK%=13: LATCHPIN%=10
80 CALL clbsegment595clear(SERIALDATA%, SHIFTCLOCK%, LATCHPIN%, RESULT%)
90 IF RESULT% < 0 THEN 9000
100 MILLISECONDS%=600
110 CALL clbdelayms(MILLISECONDS%, RESULT%)
120 IF RESULT% < 0 THEN 9000
130 SERIALDATA%=11: SHIFTCLOCK%=13: LATCHPIN%=10: DIGIT%=10
140 CALL clbsegment595digit(SERIALDATA%, SHIFTCLOCK%, LATCHPIN%, DIGIT%, RESULT%)
150 IF RESULT% < 0 THEN 9000
160 MILLISECONDS%=600
170 CALL clbdelayms(MILLISECONDS%, RESULT%)
180 IF RESULT% < 0 THEN 9000
190 PRINT RESULT%
200 END
9000 PRINT RESULT%
9010 END
```

</details>

<details>
<summary>CrispBASIC</summary>

```basic
REM USE CRISPLIB gpio, seven-segment
serialdata% = 11
shiftclock% = 13
latchpin% = 10
digit% = 10
result% = FNCircuitSegment595Digit(serialdata%, shiftclock%, latchpin%, digit%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
milliseconds% = 600
result% = FNCircuitDelayMs(milliseconds%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
result% = FNCircuitSegment595Clear(serialdata%, shiftclock%, latchpin%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
result% = FNCircuitDelayMs(milliseconds%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
result% = FNCircuitSegment595Digit(serialdata%, shiftclock%, latchpin%, digit%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
result% = FNCircuitDelayMs(milliseconds%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
PRINT result%
END
```

</details>

<details>
<summary>CrispLogo</summary>

```logo
to demo
  ; serial data = 11, shift clock = 13, latch pin = 10, digit = 10
  make "result (clsegment595digit 11 13 10 10)
  if :result < 0 [print :result stop]
  ; milliseconds = 600
  make "result (cldelayms 600)
  if :result < 0 [print :result stop]
  ; serial data = 11, shift clock = 13, latch pin = 10
  make "result (clsegment595clear 11 13 10)
  if :result < 0 [print :result stop]
  ; milliseconds = 600
  make "result (cldelayms 600)
  if :result < 0 [print :result stop]
  ; serial data = 11, shift clock = 13, latch pin = 10, digit = 10
  make "result (clsegment595digit 11 13 10 10)
  if :result < 0 [print :result stop]
  ; milliseconds = 600
  make "result (cldelayms 600)
  if :result < 0 [print :result stop]
  print :result
end
demo
```

</details>

<details>
<summary>Cowgol</summary>

```cowgol
include "cowgol.coh";
include "circuit.coh";
include "peripherals.coh";
var result: int16;
# serial data = 11, shift clock = 13, latch pin = 10, digit = 10
result := ClSegment595Digit(11, 13, 10, 10);
if result < 0 then ExitWithError(); end if;
# milliseconds = 600
result := ClDelayMs(600);
if result < 0 then ExitWithError(); end if;
# serial data = 11, shift clock = 13, latch pin = 10
result := ClSegment595Clear(11, 13, 10);
if result < 0 then ExitWithError(); end if;
# milliseconds = 600
result := ClDelayMs(600);
if result < 0 then ExitWithError(); end if;
# serial data = 11, shift clock = 13, latch pin = 10, digit = 10
result := ClSegment595Digit(11, 13, 10, 10);
if result < 0 then ExitWithError(); end if;
# milliseconds = 600
result := ClDelayMs(600);
if result < 0 then ExitWithError(); end if;
print_i16(result as uint16); print_nl();
```

</details>

<details>
<summary>ACK Pascal</summary>

```pascal
program demo(output);
var result: integer;
function ClSegment595Digit(serialdata, shiftclock, latchpin, digit: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
function ClSegment595Clear(serialdata, shiftclock, latchpin: integer): integer; extern;
begin
  { serial data = 11, shift clock = 13, latch pin = 10, digit = 10 }
  result := ClSegment595Digit(11, 13, 10, 10);
  if result < 0 then halt;
  { milliseconds = 600 }
  result := ClDelayMs(600);
  if result < 0 then halt;
  { serial data = 11, shift clock = 13, latch pin = 10 }
  result := ClSegment595Clear(11, 13, 10);
  if result < 0 then halt;
  { milliseconds = 600 }
  result := ClDelayMs(600);
  if result < 0 then halt;
  { serial data = 11, shift clock = 13, latch pin = 10, digit = 10 }
  result := ClSegment595Digit(11, 13, 10, 10);
  if result < 0 then halt;
  { milliseconds = 600 }
  result := ClDelayMs(600);
  if result < 0 then halt;
  writeln(result:1)
end.
```

</details>

## Functions

### Segment595Digit(serial_data, shift_clock, latch_pin, digit)

Display 0–9 or A, b, C, d, E, F. The decimal point stays off. Returns 0 on success.

- `serial_data` — SER output pin on the controller for a 595, or the pin wired to QH for a 165.
- `shift_clock` — GPIO wired to the shift clock input.
- `latch_pin` — GPIO wired to RCLK.
- `digit` — Hexadecimal digit, 0–15.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbsegment595digit(SERIALDATA%, SHIFTCLOCK%, LATCHPIN%, DIGIT%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitSegment595Digit(serialdata%, shiftclock%, latchpin%, digit%)` | `result%` |
| CrispLogo | `make "result (clsegment595digit :serial_data :shift_clock :latch_pin :digit)` | `:result` |
| Cowgol | `result := ClSegment595Digit(serial_data, shift_clock, latch_pin, digit);` | `result: int16` |
| ACK Pascal | `result := ClSegment595Digit(serial_data, shift_clock, latch_pin, digit);` | `result: integer` |

</details>

### Segment595Clear(serial_data, shift_clock, latch_pin)

Turn off all segments. Returns 0 on success.

- `serial_data` — SER output pin on the controller for a 595, or the pin wired to QH for a 165.
- `shift_clock` — GPIO wired to the shift clock input.
- `latch_pin` — GPIO wired to RCLK.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbsegment595clear(SERIALDATA%, SHIFTCLOCK%, LATCHPIN%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitSegment595Clear(serialdata%, shiftclock%, latchpin%)` | `result%` |
| CrispLogo | `make "result (clsegment595clear :serial_data :shift_clock :latch_pin)` | `:result` |
| Cowgol | `result := ClSegment595Clear(serial_data, shift_clock, latch_pin);` | `result: int16` |
| ACK Pascal | `result := ClSegment595Clear(serial_data, shift_clock, latch_pin);` | `result: integer` |

</details>

## Tested boards and languages

| Execution route | Board profiles | Languages | Scope and evidence |
| --- | --- | --- | --- |
| Hosted Circuit | Arduino Uno R3, Arduino Nano (classic), Arduino Mega, Raspberry Pi Pico (RP2040), STM32F030F4, STC89C52RC, micro:bit breakout, ESP8266 | All five | Named APIs with measured output patterns, shifted input, segment currents, or ADC conversion. [Replay and setup](../gpio-peripheral-batch.md) |
| Native simulator | Arduino Uno R3, Arduino Nano (classic) | All five | Compiled 16 MHz ATmega328P firmware. Verified input order, LED current, live keypad and temperature variation, and unchanged gallery defaults. [Replay and setup](../atmega328p-gpio-peripherals.md) |
| Native simulator | Raspberry Pi Pico (RP2040) | All five | Compiled RP2040 UF2. Wired 3.3 V fixture, live inputs, shift and ADC line fault cases. [Replay and setup](../pico-gpio-peripherals.md) |
| Native simulator | STM32F030F4, STM32G030C6 | All five | Compiled Cortex-M firmware. Separate wired 3.3 V shift/ADC and keypad fixtures, live input and simulator fault checks. [Replay and setup](../stm32-gpio-peripherals.md) |
| Native simulator | micro:bit V2 breakout | All five | Compiled nRF52833 firmware. Separate wired 3.3 V shift/ADC and nonconsecutive keypad fixtures, live input and simulator fault checks. [Replay and setup](../microbit-v2-gpio-peripherals.md) |
| Native simulator | STC89C52RC | All five | Native 8051 firmware in three 8 KiB fixtures. Port 1 quasi-bidirectional keypad and 5 V MCP3008 reference. [Replay and setup](../stc89-gpio-peripherals.md) |
| Native simulator | Z80/CP/M with port latch | All five | Native COM programs with extracted ports, a 5 V MCP3008 reference, and low-side keypad row switches. [Replay and setup](../z80-gpio-peripherals.md) |
| Native simulator | 65C02 with W65C22 | All five | Native 32 KiB ROMs on the Eater and G-Pascal console profiles, with a 5 V MCP3008 reference and VIA keypad rows released as inputs. [Replay and setup](../w65c22-gpio-peripherals.md) |
| Native simulator | Raspberry Pi Pico 2 (RP2350) | All five | Measure LED currents for the displayed digit and clear the display. [Replay and setup](../pico-gpio-peripherals.md) |
| Native simulator | Raspberry Pi Pico (RP2040), Raspberry Pi Pico 2 (RP2350) | All five | A common-cathode digit shows hexadecimal A for 100 ms, clears, then restores A so it remains visible. [Replay and setup](../pico-gpio-device-cards.md) |
| Native simulator | Arduino Uno R3, Arduino Nano (classic) | All five | A common-cathode digit shows hexadecimal A for 100 ms, clears, then restores A so it remains visible. [Replay and setup](../avr-gpio-device-cards.md) |
| Native simulator | STM32F030F4, STM32G030C6, micro:bit V2 breakout | All five | The common-cathode digit shows hexadecimal A for 100 ms, clears, then restores A. [Replay and setup](../stm32-microbit-gpio-device-cards.md) |
| Native simulator | STC89C52RC, Z80/CP/M with port latch | All five | The common-cathode digit shows hexadecimal A, clears, then restores A. [Replay and setup](../retro-gpio-device-cards.md) |
| Native simulator | Eater 65C02 with W65C22 | CrispBASIC, CrispLogo, Cowgol | The common-cathode digit shows hexadecimal A, clears, then restores A. [Replay and setup](../retro-gpio-device-cards.md) |
| Native simulator | G-Pascal 65C02 with W65C22 | ACK EM BASIC, ACK Pascal | The common-cathode digit shows hexadecimal A, clears, then restores A. [Replay and setup](../retro-gpio-device-cards.md) |
| Native simulator | STC89C52RC | All five | Shared shift and ADC clock. Checks display latch, shift input, live TMP36 output, wrong input strap and grounded ADC DOUT. [Replay and setup](../stc89-gpio-peripherals.md#combined-digital-and-analog-workbench) |
| Native simulator | Arduino Uno R3, Arduino Nano (classic), Raspberry Pi Pico (RP2040), Raspberry Pi Pico 2 (RP2350), micro:bit V2 breakout, STM32F030F4, STM32G030C6, STC89C52RC, Z80/CP/M | All five | Shared clock for the two shift registers. Checks the received bits, latched output and LED current, digit clear, and a wrong input strap. [Replay and setup](../shift-registers-workbench.md) |
| Native simulator | Eater 6502 with W65C22 | CrispBASIC, CrispLogo, Cowgol | Shared clock for the two shift registers. Checks the received bits, latched output and LED current, digit clear, and a wrong input strap. [Replay and setup](../shift-registers-workbench.md) |
| Native simulator | G-Pascal 65C02 with W65C22 | ACK EM BASIC, ACK Pascal | Shared clock for the two shift registers. Checks the received bits, latched output and LED current, digit clear, and a wrong input strap. [Replay and setup](../shift-registers-workbench.md) |

All five means ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, and ACK Pascal. Other board and language combinations await a provider, toolchain, or wired replay.

Physical board measurements are pending.

## Wiring and replay

- [Fixture wiring and replay](../gpio-peripheral-batch.md)

## Library source

- [Shared C implementation](../../include/crisp/circuit_gadgets.h)
- [CrispBASIC implementation](../../bindings/basic/gpio-peripherals.bas)

[Native C declarations](../../include/crisp/circuit_api.h) · [Board provider ABI](../circuit-peripherals.md#how-the-operation-ids-work)
