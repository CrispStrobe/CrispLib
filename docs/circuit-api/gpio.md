# GPIO and buttons

Configure a pin before using it. A switch wired to ground with a pull-up reads 1 when released and 0 when pressed.

## How it works

An output drives an electrical logic level. A pull-up gives an input a defined high level while the switch is open, and the closed switch pulls it to ground. Mechanical contacts can bounce.

## How to use it

The quick start reads a button on D2. Connect the button between D2 and ground. The internal pull-up requires provider support.

Configure the button as a pull-up input and use active level 0. Start with state 0 and keep a separate state for each button. To debounce, try polling every 5 ms with a threshold of 3 samples. Keep the new state only after a successful call, and pass both the old and new states to ButtonEvent. A hold produces one press event. The quick start waits briefly and prints 1 for a pressed button or 0 for a released button.

[Set up the Circuit library](README.md) · [Platform coverage](../circuit-platforms.md)

## Quick start

Choose your language. A negative return is an error. Read functions return the reading directly.

<details>
<summary>ACK EM BASIC</summary>

```basic
10 PIN%=2
20 CALL clbgpioinputpullup(PIN%, RESULT%)
30 IF RESULT% < 0 THEN 9000
40 MILLISECONDS%=10
50 CALL clbdelayms(MILLISECONDS%, RESULT%)
60 IF RESULT% < 0 THEN 9000
70 PIN%=2: ACTIVELEVEL%=0: SAMPLES%=1: STATE%=0
80 CALL clbbuttonpoll(PIN%, ACTIVELEVEL%, SAMPLES%, STATE%, RESULT%)
90 IF RESULT% < 0 THEN 9000
100 STATE%=RESULT%
110 CALL clbbuttonispressed(STATE%, RESULT%)
120 IF RESULT% < 0 THEN 9000
130 PRINT RESULT%
140 END
9000 PRINT RESULT%
9010 END
```

</details>

<details>
<summary>CrispBASIC</summary>

```basic
REM USE CRISPLIB gpio
pin% = 2
result% = FNCircuitGpioInputPullup(pin%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
milliseconds% = 10
result% = FNCircuitDelayMs(milliseconds%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
activelevel% = 0
samples% = 1
state% = 0
result% = FNCircuitButtonPoll(pin%, activelevel%, samples%, state%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
result% = FNCircuitButtonIsPressed(result%)
IF result% < 0 THEN ERROR 100, "Circuit call failed"
PRINT result%
END
```

</details>

<details>
<summary>CrispLogo</summary>

```logo
to demo
  ; pin = 2
  make "result (clgpioinputpullup 2)
  if :result < 0 [print :result stop]
  ; milliseconds = 10
  make "result (cldelayms 10)
  if :result < 0 [print :result stop]
  ; pin = 2, active level = 0, samples = 1, state = 0
  make "result (clbuttonpoll 2 0 1 0)
  if :result < 0 [print :result stop]
  make "result (clbuttonispressed :result)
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
# pin = 2
result := ClGpioInputPullup(2);
if result < 0 then ExitWithError(); end if;
# milliseconds = 10
result := ClDelayMs(10);
if result < 0 then ExitWithError(); end if;
# pin = 2, active level = 0, samples = 1, state = 0
result := ClButtonPoll(2, 0, 1, 0);
if result < 0 then ExitWithError(); end if;
result := ClButtonIsPressed(result);
if result < 0 then ExitWithError(); end if;
print_i16(result as uint16); print_nl();
```

</details>

<details>
<summary>ACK Pascal</summary>

```pascal
program demo(output);
var result: integer;
function ClGpioInputPullup(pin: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
function ClButtonPoll(pin, activelevel, samples, state: integer): integer; extern;
function ClButtonIsPressed(state: integer): integer; extern;
begin
  { pin = 2 }
  result := ClGpioInputPullup(2);
  if result < 0 then halt;
  { milliseconds = 10 }
  result := ClDelayMs(10);
  if result < 0 then halt;
  { pin = 2, active level = 0, samples = 1, state = 0 }
  result := ClButtonPoll(2, 0, 1, 0);
  if result < 0 then halt;
  result := ClButtonIsPressed(result);
  if result < 0 then halt;
  writeln(result:1)
end.
```

</details>

## Functions

### GpioInput(pin)

Configure a high-impedance input. Returns 0.

- `pin` — Circuit pin number for the board.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbgpioinput(PIN%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitGpioInput(pin%)` | `result%` |
| CrispLogo | `make "result (clgpioinput :pin)` | `:result` |
| Cowgol | `result := ClGpioInput(pin);` | `result: int16` |
| ACK Pascal | `result := ClGpioInput(pin);` | `result: integer` |

</details>

### GpioOutput(pin)

Configure an output. Returns 0. Write the desired level explicitly after configuration.

- `pin` — Circuit pin number for the board.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbgpiooutput(PIN%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitGpioOutput(pin%)` | `result%` |
| CrispLogo | `make "result (clgpiooutput :pin)` | `:result` |
| Cowgol | `result := ClGpioOutput(pin);` | `result: int16` |
| ACK Pascal | `result := ClGpioOutput(pin);` | `result: integer` |

</details>

### GpioInputPullup(pin)

Configure an input with its internal pull-up enabled. Returns 0 or an error on a provider without that mode.

- `pin` — Circuit pin number for the board.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbgpioinputpullup(PIN%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitGpioInputPullup(pin%)` | `result%` |
| CrispLogo | `make "result (clgpioinputpullup :pin)` | `:result` |
| Cowgol | `result := ClGpioInputPullup(pin);` | `result: int16` |
| ACK Pascal | `result := ClGpioInputPullup(pin);` | `result: integer` |

</details>

### GpioWrite(pin, level)

Drive a configured output low (0) or high (1). Returns 0.

- `pin` — Circuit pin number for the board.
- `level` — Digital level, 0 or 1.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbgpiowrite(PIN%, LEVEL%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitGpioWrite(pin%, level%)` | `result%` |
| CrispLogo | `make "result (clgpiowrite :pin :level)` | `:result` |
| Cowgol | `result := ClGpioWrite(pin, level);` | `result: int16` |
| ACK Pascal | `result := ClGpioWrite(pin, level);` | `result: integer` |

</details>

### GpioRead(pin)

Return the sampled level, 0 or 1.

- `pin` — Circuit pin number for the board.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbgpioread(PIN%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitGpioRead(pin%)` | `result%` |
| CrispLogo | `make "result (clgpioread :pin)` | `:result` |
| Cowgol | `result := ClGpioRead(pin);` | `result: int16` |
| ACK Pascal | `result := ClGpioRead(pin);` | `result: integer` |

</details>

### DelayMs(milliseconds)

Wait for the requested interval in milliseconds. Returns 0.

- `milliseconds` — Delay in milliseconds, 0–32767.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbdelayms(MILLISECONDS%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitDelayMs(milliseconds%)` | `result%` |
| CrispLogo | `make "result (cldelayms :milliseconds)` | `:result` |
| Cowgol | `result := ClDelayMs(milliseconds);` | `result: int16` |
| ACK Pascal | `result := ClDelayMs(milliseconds);` | `result: integer` |

</details>

### ButtonDebounce(state, level, samples)

Return the next debounce state. Pass the previous return value back as state. Bit 0 is the stable level. Initialize state to the first reading and sample at regular intervals. Samples is the number of consecutive matching reads, from 1 to 255.

- `state` — Packed state returned by the previous debounce call.
- `level` — Digital level, 0 or 1.
- `samples` — Number of consecutive matching readings, 1–255.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbbuttondebounce(STATE%, LEVEL%, SAMPLES%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitButtonDebounce(state%, level%, samples%)` | `result%` |
| CrispLogo | `make "result (clbuttondebounce :state :level :samples)` | `:result` |
| Cowgol | `result := ClButtonDebounce(state, level, samples);` | `result: int16` |
| ACK Pascal | `result := ClButtonDebounce(state, level, samples);` | `result: integer` |

</details>

### ButtonPoll(pin, active_level, samples, state)

Read the GPIO and debounce one sample. Pass 0 for a pressed-low switch or 1 for a pressed-high switch. Start with state 0, keep the returned state for the next poll, and use the same sample threshold at a regular interval. Returns a negative status on error.

- `pin` — Circuit pin number for the board.
- `active_level` — Electrical level when the button is pressed, 0 or 1.
- `samples` — Number of consecutive matching readings, 1–255.
- `state` — Packed state returned by the previous debounce call.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbbuttonpoll(PIN%, ACTIVELEVEL%, SAMPLES%, STATE%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitButtonPoll(pin%, activelevel%, samples%, state%)` | `result%` |
| CrispLogo | `make "result (clbuttonpoll :pin :active_level :samples :state)` | `:result` |
| Cowgol | `result := ClButtonPoll(pin, active_level, samples, state);` | `result: int16` |
| ACK Pascal | `result := ClButtonPoll(pin, active_level, samples, state);` | `result: integer` |

</details>

### ButtonIsPressed(state)

Return 1 if the debounced button is pressed, 0 if released, or −1 for invalid state.

- `state` — Packed state returned by the previous debounce call.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbbuttonispressed(STATE%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitButtonIsPressed(state%)` | `result%` |
| CrispLogo | `make "result (clbuttonispressed :state)` | `:result` |
| Cowgol | `result := ClButtonIsPressed(state);` | `result: int16` |
| ACK Pascal | `result := ClButtonIsPressed(state);` | `result: integer` |

</details>

### ButtonEvent(previous_state, current_state)

Compare two consecutive states. Returns 1 for a press, 2 for a release, 0 for no change, or −1 for invalid state.

- `previous_state` — State held immediately before the latest scan or poll.
- `current_state` — Packed state returned by the latest scan or poll.

<details>
<summary>See calls in each language</summary>

| Language | Example call | Result |
| --- | --- | --- |
| ACK EM BASIC | `CALL clbbuttonevent(PREVIOUSSTATE%, CURRENTSTATE%, RESULT%)` | `RESULT%` |
| CrispBASIC | `result% = FNCircuitButtonEvent(previousstate%, currentstate%)` | `result%` |
| CrispLogo | `make "result (clbuttonevent :previous_state :current_state)` | `:result` |
| Cowgol | `result := ClButtonEvent(previous_state, current_state);` | `result: int16` |
| ACK Pascal | `result := ClButtonEvent(previous_state, current_state);` | `result: integer` |

</details>

## Tested boards and languages

| Execution route | Board profiles | Languages | Scope and evidence |
| --- | --- | --- | --- |
| Hosted Circuit | Arduino Uno R3, Arduino Nano (classic), Raspberry Pi Pico (RP2040), micro:bit breakout, STM32F030F4, STC89C52RC | All five | Named portable APIs. See below for native-only methods. [Replay and setup](../circuit-platforms.md#circuit-editor-chip-choices) |
| Native simulator | Raspberry Pi Pico (RP2040) | All five |  [Replay and setup](../pico-gpio-motor.md) |
| Native simulator | STM32F030F4, STM32G030C6 | All five |  [Replay and setup](../stm32f030-gpio-motor.md) |
| Native simulator | Eater 6502 with W65C22 | CrispBASIC, CrispLogo, Cowgol |  [Replay and setup](../w65c22-gpio-motor.md) |
| Native simulator | G-Pascal 65C02 with W65C22 | ACK EM BASIC, ACK Pascal |  [Replay and setup](../w65c22-gpio-motor.md) |
| Native simulator | STC89C52RC | All five | Named Port 1 GPIO, button debounce, Timer 0 delay and L293D. [Replay and setup](../stc89-circuit.md) |
| Native simulator | micro:bit V2 | All five | Native nRF52833 GPIO, button debounce, LED and L293D. [Replay and setup](../microbit-v2-circuit.md) |
| Native simulator | Raspberry Pi Pico 2 (RP2350) | All five | GP2 button debounce, GP13 digital output, and a held-button replay. [Replay and setup](../pico-gpio-motor.md) |
| Native simulator | Raspberry Pi Pico (RP2040), Raspberry Pi Pico 2 (RP2350) | All five | Standalone raw input, digital LED, and debounced button lessons. Checks the active-low states and LED current. [Replay and setup](../pico-basic-gpio-cards.md) |
| Native simulator | STM32F030F4, STM32G030C6 | All five | Standalone raw input, digital LED, and debounced button lessons. Checks the active-low states and LED current. [Replay and setup](../stm32-basic-gpio-cards.md) |
| Native simulator | Uno R3, classic Nano | All five | Standalone button input, digital LED, and debounced button lessons. Checks active-low states and LED current. [Replay and setup](../avr-basic-gpio-cards.md) |
| Native simulator | STC89C52RC | All five | Standalone button input, digital LED, and debounce on Port 1. [Replay and setup](../stc89-basic-gpio-cards.md) |
| Native simulator | Z80/CP/M | All five | Standalone button input, digital LED, and debounce through the input buffer and output latch. [Replay and setup](../z80-basic-gpio-cards.md) |
| Native simulator | 65C02 with W65C22 | All five | Standalone button input, digital LED, and debounce. The PB5 button uses an external pull-up. [Replay and setup](../w65c22-basic-gpio-cards.md) |
| Native simulator | micro:bit V2 | All five | Standalone button input, digital LED, and debounced button. Checks GPIO state and LED current. [Replay and setup](../microbit-basic-gpio-cards.md) |
| Native simulator | Arduino Uno R3, Arduino Nano (classic), Raspberry Pi Pico (RP2040), Raspberry Pi Pico 2 (RP2350), STM32F030F4, STM32G030C6, Z80/CP/M | All five | Continuous button and LED. Repeated press and release, open switch and LED connections, and power-off while the LED is lit. [Replay and setup](../continuous-button-led.md) |
| Native simulator | Eater 6502 with W65C22 | CrispBASIC, CrispLogo, Cowgol | Continuous button and LED. Repeated press and release, open switch and LED connections, and power-off while the LED is lit. [Replay and setup](../continuous-button-led.md) |
| Native simulator | G-Pascal 65C02 with W65C22 | ACK EM BASIC, ACK Pascal | Continuous button and LED. Repeated press and release, open switch and LED connections, and power-off while the LED is lit. [Replay and setup](../continuous-button-led.md) |
| Native simulator | Arduino Uno R3, Arduino Nano (classic) | All five | Combined button debounce, LED PWM and L293D. Checks current, both directions, brake, coast, a held button, and timer faults. [Replay and setup](../gpio-motor-workbench.md) |
| Native simulator | Eater 6502 with W65C22 | CrispBASIC, CrispLogo, Cowgol | Combined button debounce, LED PWM and L293D. Checks current, both directions, brake, coast, a held button, and timer faults. [Replay and setup](../gpio-motor-workbench.md) |
| Native simulator | G-Pascal 65C02 with W65C22 | ACK EM BASIC, ACK Pascal | Combined button debounce, LED PWM and L293D. Checks current, both directions, brake, coast, a held button, and timer faults. [Replay and setup](../gpio-motor-workbench.md) |
| Native simulator | micro:bit V2 breakout, STC89C52RC, Z80/CP/M | All five | Combined button debounce, LED PWM and L293D. Checks current, both directions, brake, coast, enable at reset and a held button. [Replay and setup](../gpio-motor-workbench.md) |

All five means ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, and ACK Pascal. Other board and language combinations await a provider, toolchain, or wired replay.

Physical board measurements are pending.

The digital helpers on this page were tested in editable Circuit programs in all five languages and as compiled CrispBASIC firmware on the STC89 simulator. The earlier native gallery records above cover the firmware and calls listed in each linked replay.

[Digital helper test results](https://github.com/CrispStrobe/crispwright/blob/main/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#digital-input-and-output-examples)

## Wiring and native builds

- [Wiring and firmware examples](../w65c22-gpio-motor.md)

[Digital helper implementation](../../include/crisp/circuit_digital.h) · [CrispBASIC digital helpers](../../bindings/basic/digital-controls.bas)


[Native C declarations](../../include/crisp/circuit_api.h) · [Board provider ABI](../circuit-peripherals.md#how-the-operation-ids-work)
