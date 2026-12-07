# Button and GPIO

Configure a digital pad, read or write its level, and debounce a switch with caller-owned state. An active-low button reads 0 when pressed.

## Function reference

| Function | Operation ID | Arguments | Definition and return value |
| --- | ---: | --- | --- |
| Configure pin | `1` | `pin, mode` | Modes are 0 input, 1 output, and 2 input with pull-up. An output starts low. Returns 0. |
| Write pin | `2` | `pin, level` | Write 0 (low) or 1 (high) to an output. Returns 0. |
| Configure button | `1` | `pin, mode` | Here D2 uses the internal pull-up. Returns 0. |
| Read pin | `3` | `pin` | Read the solved digital level 0 or 1. Configure the pin first. |
| Debounce | `5` | `state, level, samples` | Return the next packed state. Bit 0 is the stable level. Start from 0 or 1, use a threshold of 1–255, and pass the previous result at each sample. C uses `crisp_gpio_debounce(state, level, samples)`. |
| Wait | `4` | `milliseconds` | Wait or advance simulator time. Returns 0. The example uses a 10 ms debounce interval. |

[Native C declarations](../../include/crisp/gpio.h) · [Operation ID and language calling conventions](../circuit-peripherals.md#how-the-operation-ids-work)

## Examples by language

Initialize the provider and use the pin numbers for your board. Where a
snippet uses Uno I²C wiring, 19 and 18 mean A5 and A4. Change these if
your board guide uses a different pin pair. Check each returned status
before continuing. CrispBASIC dispatcher examples use the Circuit-enabled
compact native profile.

<details>
<summary>ACK EM BASIC</summary>

```basic
10 REM Configure pin
20 OP%=1: A%=13: B%=1: C%=0: D%=0
30 CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)

40 REM Write pin
50 OP%=2: A%=13: B%=1: C%=0: D%=0
60 CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)

70 REM Configure button
80 OP%=1: A%=2: B%=2: C%=0: D%=0
90 CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)

100 REM Read pin
110 OP%=3: A%=2: B%=0: C%=0: D%=0
120 CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)

130 REM Debounce
140 OP%=5: A%=0: B%=1: C%=3: D%=0
150 CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)

160 REM Wait
170 OP%=4: A%=10: B%=0: C%=0: D%=0
180 CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)
190 END
```

</details>

<details>
<summary>CrispBASIC</summary>

```basic
REM Configure pin
result% = FNclcircuit(1, 13, 1, 0, 0)

REM Write pin
result% = FNclcircuit(2, 13, 1, 0, 0)

REM Configure button
result% = FNclcircuit(1, 2, 2, 0, 0)

REM Read pin
result% = FNclcircuit(3, 2, 0, 0, 0)

REM Debounce
result% = FNclcircuit(5, 0, 1, 3, 0)

REM Wait
result% = FNclcircuit(4, 10, 0, 0, 0)
```

</details>

<details>
<summary>CrispLogo</summary>

```logo
; Configure pin
make "result (clcircuit 1 13 1 0 0)

; Write pin
make "result (clcircuit 2 13 1 0 0)

; Configure button
make "result (clcircuit 1 2 2 0 0)

; Read pin
make "result (clcircuit 3 2 0 0 0)

; Debounce
make "result (clcircuit 5 0 1 3 0)

; Wait
make "result (clcircuit 4 10 0 0 0)
```

</details>

<details>
<summary>Cowgol</summary>

```cowgol
include "circuit.coh";
var result: int16;

# Configure pin
result := ClCircuit(1, 13, 1, 0, 0);

# Write pin
result := ClCircuit(2, 13, 1, 0, 0);

# Configure button
result := ClCircuit(1, 2, 2, 0, 0);

# Read pin
result := ClCircuit(3, 2, 0, 0, 0);

# Debounce
result := ClCircuit(5, 0, 1, 3, 0);

# Wait
result := ClCircuit(4, 10, 0, 0, 0);
```

</details>

<details>
<summary>ACK Pascal</summary>

```pascal
{ In the declaration section }
function clcircuit(service, a, b, c, d: integer): integer; extern;

{ In the program body, with result declared as integer }
{ Configure pin }
result := clcircuit(1, 13, 1, 0, 0);

{ Write pin }
result := clcircuit(2, 13, 1, 0, 0);

{ Configure button }
result := clcircuit(1, 2, 2, 0, 0);

{ Read pin }
result := clcircuit(3, 2, 0, 0, 0);

{ Debounce }
result := clcircuit(5, 0, 1, 3, 0);

{ Wait }
result := clcircuit(4, 10, 0, 0, 0);
```

</details>

## Wiring, native builds, and complete programs

- [GPIO and debounce routines](../gpio.md)
- [Pico wiring and runnable programs](../pico-gpio-motor.md)
