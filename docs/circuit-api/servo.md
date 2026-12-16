# RC servo

Send a finite train of standard 20 ms frames. Keep sending frames if the servo needs to keep holding position. The microsecond functions use the native RP2040 provider. For a continuous-rotation servo, send its calibrated neutral pulse before ending a run.

Connect the signal to an output-capable pin. Connect motor power and ground according to the servo and share ground with the controller.

[Set up the Circuit library](README.md) · [Platform coverage](../circuit-platforms.md)

## Tested boards and languages

| Execution route | Board profiles | Languages | Scope and evidence |
| --- | --- | --- | --- |
| Hosted Circuit | Arduino Uno R3, Arduino Nano (classic), Raspberry Pi Pico (RP2040), micro:bit breakout, STM32F030F4, STC89C52RC | All five | Named portable APIs. See below for native-only methods. [Replay and setup](../circuit-platforms.md#circuit-editor-chip-choices) |
| Native simulator | Raspberry Pi Pico (RP2040) | All five |  [Replay and setup](../pico-bmp-servo.md) |
| Native simulator | STM32F030F4, STM32G030C6 | All five |  [Replay and setup](../stm32f030-gpio-motor.md) |
| Native simulator | Arduino Uno R3, Arduino Nano (classic), micro:bit V2, Raspberry Pi Pico (RP2040), STM32F030F4, STM32G030C6 | All five | 1 ms and 2 ms pulses in 20 ms frames, verified servo movement, and output released low. [Replay and setup](../native-display-sensor-servo.md) |
| Native simulator | STC89C52RC | All five | Timer 0 drives P1.0 with 1 ms and 2 ms pulses in 20 ms frames. Verifies shaft movement, idle-low output, and disconnected signal behavior. [Replay and setup](../native-display-sensor-servo.md#bmp280-and-rc-servo-on-stc89c52rc) |
| Native simulator | Raspberry Pi Pico 2 (RP2350) | All five | GP9 produces 1 ms and 2 ms pulses in 20 ms frames. Checks movement, idle-low output, and a disconnected signal. [Replay and setup](../native-display-sensor-servo.md#pico-2-rp2350) |

All five means ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, and ACK Pascal. Other board and language combinations await a provider, toolchain, or wired replay.

Physical board measurements are pending.

## Quick start

Choose your language. A negative return is an error. Read functions return the reading directly.

<details>
<summary>ACK EM BASIC</summary>

```basic
10 PIN%=9
20 CALL clbgpiooutput(PIN%, RESULT%)
30 IF RESULT% < 0 THEN 9000
40 PIN%=9: PULSE%=1: FRAMES%=20
50 CALL clbservopulse(PIN%, PULSE%, FRAMES%, RESULT%)
60 IF RESULT% < 0 THEN 9000
70 PIN%=9: PULSE%=2: FRAMES%=20
80 CALL clbservopulse(PIN%, PULSE%, FRAMES%, RESULT%)
90 IF RESULT% < 0 THEN 9000
100 PRINT RESULT%
110 END
9000 PRINT RESULT%
9010 END
```

</details>

<details>
<summary>CrispBASIC</summary>

```basic
REM USE CRISPLIB gpio, servo
result% = FNCircuitGpioOutput(9)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
result% = FNCircuitServoPulse(9, 1, 20)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
result% = FNCircuitServoPulse(9, 2, 20)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
PRINT result%
END
```

</details>

<details>
<summary>CrispLogo</summary>

```logo
to demo
  make "result (clgpiooutput 9)
  if :result < 0 [print :result stop]
  make "result (clservopulse 9 1 20)
  if :result < 0 [print :result stop]
  make "result (clservopulse 9 2 20)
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
result := ClGpioOutput(9);
if result < 0 then ExitWithError(); end if;
result := ClServoPulse(9, 1, 20);
if result < 0 then ExitWithError(); end if;
result := ClServoPulse(9, 2, 20);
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
function ClServoPulse(pin, pulse, frames: integer): integer; extern;
begin
  result := ClGpioOutput(9);
  if result < 0 then halt;
  result := ClServoPulse(9, 1, 20);
  if result < 0 then halt;
  result := ClServoPulse(9, 2, 20);
  if result < 0 then halt;
  writeln(result:1)
end.
```

</details>

## Functions

### ServoPulse(pin, pulse, frames)

Send frames pulses. Pulse is 1 or 2 ms and the period is 20 ms. Returns 0.

- `pin` — Circuit pin number for the board.
- `pulse` — Pulse high time in whole milliseconds, 1 or 2.
- `frames` — Number of 20 ms frames.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbservopulse(PIN%, PULSE%, FRAMES%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitServoPulse(pin%, pulse%, frames%)` | `result%` |
| CrispLogo | `make "result (clservopulse :pin :pulse :frames)` | `:result` |
| Cowgol | `result := ClServoPulse(pin, pulse, frames);` | `result: int16` |
| ACK Pascal | `result := ClServoPulse(pin, pulse, frames);` | `result: integer` |

</details>

### ServoPulseUs(pin, pulse_us, frames)

Send a finite train of 20 ms frames with the specified high time in microseconds. Returns 0.

- `pin` — Circuit pin number for the board.
- `pulse_us` — Pulse high time in microseconds, 500–2500.
- `frames` — Number of 20 ms frames.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbservopulseus(PIN%, PULSEUS%, FRAMES%, RESULT%)` | `RESULT%` |
| CrispBASIC (native) | `result% = FNCircuitServoPulseUs(pin%, pulseus%, frames%)` | `result%` |
| CrispLogo | `make "result (clservopulseus :pin :pulse_us :frames)` | `:result` |
| Cowgol | `result := ClServoPulseUs(pin, pulse_us, frames);` | `result: int16` |
| ACK Pascal | `result := ClServoPulseUs(pin, pulse_us, frames);` | `result: integer` |

</details>

### ServoPairUs(left_pin, right_pin, left_us, right_us, frames)

Send synchronized 20 ms frames on two distinct pins, with independent high times in microseconds. Returns 0.

- `left_pin` — Output pin for the left servo.
- `right_pin` — Distinct output pin for the right servo.
- `left_us` — Left pulse high time in microseconds, 500–2500.
- `right_us` — Right pulse high time in microseconds, 500–2500.
- `frames` — Number of 20 ms frames.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbservopairus(LEFTPIN%, RIGHTPIN%, LEFTUS%, RIGHTUS%, FRAMES%, RESULT%)` | `RESULT%` |
| CrispBASIC (native) | `result% = FNCircuitServoPairUs(leftpin%, rightpin%, leftus%, rightus%, frames%)` | `result%` |
| CrispLogo | `make "result (clservopairus :left_pin :right_pin :left_us :right_us :frames)` | `:result` |
| Cowgol | `result := ClServoPairUs(left_pin, right_pin, left_us, right_us, frames);` | `result: int16` |
| ACK Pascal | `result := ClServoPairUs(left_pin, right_pin, left_us, right_us, frames);` | `result: integer` |

</details>

## Wiring and native builds

- [Continuous-rotation rover firmware](../../examples/circuit/servo-rover/README.md)
- [Pico positional servo firmware](../pico-bmp-servo.md)
- [STC89 wiring, sources, and builds](../native-display-sensor-servo.md#bmp280-and-rc-servo-on-stc89c52rc)

[Native C declarations](../../include/crisp/circuit_api.h) · [Board provider ABI](../circuit-peripherals.md#how-the-operation-ids-work)
