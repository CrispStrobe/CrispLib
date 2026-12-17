# LED PWM

Generate a finite pulse train on a digital output. The pin ends low, including after a timed-provider error.

## How it works

The LED switches fully on and off during each cycle. Duty is the percentage of each cycle spent high and sets average on-time.

## How to use it

Connect an LED through a resistor. This example uses D13. Use a longer period when you want to see the individual pulses.

Wire the LED with a series resistor. Try 25% duty and a 20 ms period. That makes each cycle 5 ms high and 15 ms low. Run enough cycles to see the pattern on the circuit scope.

[Set up the Circuit library](README.md) · [Platform coverage](../circuit-platforms.md)

## Quick start

Choose your language. A negative return is an error. Read functions return the reading directly.

<details>
<summary>ACK EM BASIC</summary>

```basic
10 PIN%=13
20 CALL clbgpiooutput(PIN%, RESULT%)
30 IF RESULT% < 0 THEN 9000
40 PIN%=13: DUTY%=25: PERIOD%=400: CYCLES%=3
50 CALL clbledpulse(PIN%, DUTY%, PERIOD%, CYCLES%, RESULT%)
60 IF RESULT% < 0 THEN 9000
70 PRINT RESULT%
80 END
9000 PRINT RESULT%
9010 END
```

</details>

<details>
<summary>CrispBASIC</summary>

```basic
REM USE CRISPLIB gpio, led-pwm
pin% = 13
result% = FNCircuitGpioOutput(pin%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
duty% = 25
period% = 400
cycles% = 3
result% = FNCircuitLedPulse(pin%, duty%, period%, cycles%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
PRINT result%
END
```

</details>

<details>
<summary>CrispLogo</summary>

```logo
to demo
  ; pin = 13
  make "result (clgpiooutput 13)
  if :result < 0 [print :result stop]
  ; pin = 13, duty = 25, period = 400, cycles = 3
  make "result (clledpulse 13 25 400 3)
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
# pin = 13
result := ClGpioOutput(13);
if result < 0 then ExitWithError(); end if;
# pin = 13, duty = 25, period = 400, cycles = 3
result := ClLedPulse(13, 25, 400, 3);
if result < 0 then ExitWithError(); end if;
print_i16(result as uint16); print_nl();
```

</details>

<details>
<summary>ACK Pascal</summary>

```pascal
program demo(output);
var result: integer;
function ClGpioOutput(pin: integer): integer; extern;
function ClLedPulse(pin, duty, period, cycles: integer): integer; extern;
begin
  { pin = 13 }
  result := ClGpioOutput(13);
  if result < 0 then halt;
  { pin = 13, duty = 25, period = 400, cycles = 3 }
  result := ClLedPulse(13, 25, 400, 3);
  if result < 0 then halt;
  writeln(result:1)
end.
```

</details>

## Functions

### LedPulse(pin, duty, period, cycles)

Drive the pin for cycles periods. Duty is 0–100 percent, period is in milliseconds, and cycles must be positive. The high phase is rounded to a whole millisecond. Returns 0.

- `pin` — Circuit pin number for the board.
- `duty` — High-time percentage, 0–100.
- `period` — Length of one PWM cycle in milliseconds.
- `cycles` — Number of PWM cycles.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbledpulse(PIN%, DUTY%, PERIOD%, CYCLES%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitLedPulse(pin%, duty%, period%, cycles%)` | `result%` |
| CrispLogo | `make "result (clledpulse :pin :duty :period :cycles)` | `:result` |
| Cowgol | `result := ClLedPulse(pin, duty, period, cycles);` | `result: int16` |
| ACK Pascal | `result := ClLedPulse(pin, duty, period, cycles);` | `result: integer` |

</details>

## Tested boards and languages

| Execution route | Board profiles | Languages | Scope and evidence |
| --- | --- | --- | --- |
| Hosted Circuit | Arduino Uno R3, Arduino Nano (classic), Raspberry Pi Pico (RP2040), micro:bit breakout, STM32F030F4, STC89C52RC | All five | Named portable APIs. See below for native-only methods. [Replay and setup](../circuit-platforms.md#circuit-editor-chip-choices) |
| Native simulator | Raspberry Pi Pico (RP2040) | All five |  [Replay and setup](../pico-gpio-motor.md) |
| Native simulator | STM32F030F4, STM32G030C6 | All five |  [Replay and setup](../stm32f030-gpio-motor.md) |
| Native simulator | Eater 6502 with W65C22 | CrispBASIC, CrispLogo, Cowgol |  [Replay and setup](../w65c22-gpio-motor.md) |
| Native simulator | G-Pascal 65C02 with W65C22 | ACK EM BASIC, ACK Pascal |  [Replay and setup](../w65c22-gpio-motor.md) |
| Native simulator | Raspberry Pi Pico 2 (RP2350) | All five | GP13 LED current, 25% duty in 20 ms frames, zero and full duty, and idle-low stop. [Replay and setup](../pico-gpio-motor.md) |
| Native simulator | Raspberry Pi Pico (RP2040), Raspberry Pi Pico 2 (RP2350) | All five | Standalone PWM and PWM stop lessons. Checks duty cycles, current into the LED, and a low pin after the last pulse. [Replay and setup](../pico-basic-gpio-cards.md) |
| Native simulator | STM32F030F4, STM32G030C6 | All five | Standalone PWM and PWM stop lessons. Checks duty cycles, current into the LED, and a low pin after the last pulse. [Replay and setup](../stm32-basic-gpio-cards.md) |
| Native simulator | micro:bit V2 | All five | Standalone PWM and PWM stop. Checks duty cycles, LED current, and a low output after the last pulse. [Replay and setup](../microbit-basic-gpio-cards.md) |
| Native simulator | Uno R3, classic Nano | All five | Standalone PWM and PWM stop lessons. Checks duty cycles, LED current, and a low pin after the last pulse. [Replay and setup](../avr-basic-gpio-cards.md) |
| Native simulator | STC89C52RC | All five | Standalone LED PWM and PWM stop. Timer 0 supplies the delays and a 74HC04 drives LED current. [Replay and setup](../stc89-basic-gpio-cards.md) |
| Native simulator | Z80/CP/M | All five | Standalone LED PWM and PWM stop through the Q0 output latch. [Replay and setup](../z80-basic-gpio-cards.md) |
| Native simulator | 65C02 with W65C22 | All five | Standalone LED PWM and PWM stop. Timer 1 supplies the millisecond delays. [Replay and setup](../w65c22-basic-gpio-cards.md) |

All five means ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, and ACK Pascal. Other board and language combinations await a provider, toolchain, or wired replay.

Physical board measurements are pending.

## Wiring and native builds

- [Wiring and firmware examples](../w65c22-gpio-motor.md)

[Native C declarations](../../include/crisp/circuit_api.h) · [Board provider ABI](../circuit-peripherals.md#how-the-operation-ids-work)
