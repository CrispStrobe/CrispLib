# RC servo

Send a finite train of standard 20 ms frames. Keep sending frames if the servo needs to keep holding position.

## How it works

A servo interprets the high time of a recurring control pulse as a position command. The rest of the 20 ms frame is low. It takes multiple frames for the shaft to move to the new position.

## How to use it

Connect the signal to an output-capable pin. Connect motor power and ground according to the servo and share ground with the controller.

Power the servo from an appropriate supply with a common ground. Send a train of 1 ms pulses, then one of 2 ms pulses, and observe the movement. Check the servo specifications before relying on an exact angle.

[Set up the Circuit library](README.md) · [Platform coverage](../circuit-platforms.md)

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
pin% = 9
result% = FNCircuitGpioOutput(pin%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
pulse% = 1
frames% = 20
result% = FNCircuitServoPulse(pin%, pulse%, frames%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
pulse% = 2
result% = FNCircuitServoPulse(pin%, pulse%, frames%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
PRINT result%
END
```

</details>

<details>
<summary>CrispLogo</summary>

```logo
to demo
  ; pin = 9
  make "result (clgpiooutput 9)
  if :result < 0 [print :result stop]
  ; pin = 9, pulse = 1, frames = 20
  make "result (clservopulse 9 1 20)
  if :result < 0 [print :result stop]
  ; pin = 9, pulse = 2, frames = 20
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
# pin = 9
result := ClGpioOutput(9);
if result < 0 then ExitWithError(); end if;
# pin = 9, pulse = 1, frames = 20
result := ClServoPulse(9, 1, 20);
if result < 0 then ExitWithError(); end if;
# pin = 9, pulse = 2, frames = 20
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
  { pin = 9 }
  result := ClGpioOutput(9);
  if result < 0 then halt;
  { pin = 9, pulse = 1, frames = 20 }
  result := ClServoPulse(9, 1, 20);
  if result < 0 then halt;
  { pin = 9, pulse = 2, frames = 20 }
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

## Tested boards and languages

| Execution route | Board profiles | Languages | Scope and evidence |
| --- | --- | --- | --- |
| Hosted Circuit | Arduino Uno R3, Arduino Nano (classic), Raspberry Pi Pico (RP2040), micro:bit breakout, STM32F030F4, STC89C52RC | All five | Named portable APIs. See below for native-only methods. [Replay and setup](../circuit-platforms.md#circuit-editor-chip-choices) |
| Native simulator | Raspberry Pi Pico (RP2040) | All five |  [Replay and setup](../pico-bmp-servo.md) |
| Native simulator | STM32F030F4, STM32G030C6 | All five |  [Replay and setup](../stm32f030-gpio-motor.md) |
| Native simulator | Arduino Uno R3, Arduino Nano (classic), micro:bit V2, Raspberry Pi Pico (RP2040), STM32F030F4, STM32G030C6 | All five | 1 ms and 2 ms pulses in 20 ms frames, verified servo movement, and output released low. [Replay and setup](../native-display-sensor-servo.md) |
| Native simulator | STC89C52RC | All five | Timer 0 drives P1.0 with 1 ms and 2 ms pulses in 20 ms frames. Verifies shaft movement, idle-low output, and disconnected signal behavior. [Replay and setup](../native-display-sensor-servo.md#bmp280-and-rc-servo-on-stc89c52rc) |
| Native simulator | Raspberry Pi Pico 2 (RP2350) | All five | GP9 produces 1 ms and 2 ms pulses in 20 ms frames. Checks movement, idle-low output, and a disconnected signal. [Replay and setup](../native-display-sensor-servo.md#pico-2-rp2350) |
| Native simulator | Eater 6502 with W65C22 | CrispBASIC, CrispLogo, Cowgol | W65C22 Timer 1. Measures both pulse widths, shaft movement, idle-low output, and a disconnected signal. [Replay and setup](../retro-servo.md) |
| Native simulator | G-Pascal 65C02 with W65C22 | ACK EM BASIC, ACK Pascal | W65C22 Timer 1. Measures both pulse widths, shaft movement, idle-low output, and a disconnected signal. [Replay and setup](../retro-servo.md) |
| Native simulator | Z80/CP/M | All five | Z80 output latch. Measures both pulse widths, shaft movement, idle-low output, and a disconnected signal. [Replay and setup](../retro-servo.md) |
| Native simulator | Arduino Uno R3, Arduino Nano (classic), Raspberry Pi Pico (RP2040), Raspberry Pi Pico 2 (RP2350), STM32F030F4, STM32G030C6, micro:bit V2 breakout, STC89C52RC, 65C02/W65C22, Z80/CP/M | All five | Continuous device example. Stop releases the processor or interface pins, and Start repeats the exercise. [Replay and setup](../circuit-platforms.md#stop-and-restart-a-running-peripheral) |

All five means ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, and ACK Pascal. Other board and language combinations await a provider, toolchain, or wired replay.

Physical board measurements are pending.

## Wiring and native builds

- [Pico firmware](../pico-bmp-servo.md)
- [STC89 wiring, sources, and builds](../native-display-sensor-servo.md#bmp280-and-rc-servo-on-stc89c52rc)

[Native C declarations](../../include/crisp/circuit_api.h) · [Board provider ABI](../circuit-peripherals.md#how-the-operation-ids-work)
