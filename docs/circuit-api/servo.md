# RC servo

The provider emits finite 50 Hz control trains. Endpoint calibration depends on the servo. Use a common ground with the servo supply.

## Function reference

| Function | Operation ID | Arguments | Definition and return value |
| --- | ---: | --- | --- |
| Configure output | `1` | `pin, mode` | Set mode 1 for a low output before emitting pulses. Returns 0. |
| Send servo pulses | `35` | `pin, high time, frames` | Use 1 or 2 ms high in each 20 ms frame, with 1–1638 frames. Returns 0 and leaves the line low. The Pico C entry point is `crisp_rp2040_servo_pulses(pin, pulse_ms, frames)`. |

[Native C declarations](../../include/crisp/rp2040_servo.h) · [Operation ID and language calling conventions](../circuit-peripherals.md#how-the-operation-ids-work)

## Examples by language

Initialize the provider and use the pin numbers for your board. Where a
snippet uses Uno I²C wiring, 19 and 18 mean A5 and A4. Change these if
your board guide uses a different pin pair. Check each returned status
before continuing. CrispBASIC dispatcher examples use the Circuit-enabled
compact native profile.

<details>
<summary>ACK EM BASIC</summary>

```basic
10 REM Configure output
20 OP%=1: A%=9: B%=1: C%=0: D%=0
30 CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)

40 REM Send servo pulses
50 OP%=35: A%=9: B%=2: C%=6: D%=0
60 CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)
70 END
```

</details>

<details>
<summary>CrispBASIC</summary>

```basic
REM Configure output
result% = FNclcircuit(1, 9, 1, 0, 0)

REM Send servo pulses
result% = FNclcircuit(35, 9, 2, 6, 0)
```

</details>

<details>
<summary>CrispLogo</summary>

```logo
; Configure output
make "result (clcircuit 1 9 1 0 0)

; Send servo pulses
make "result (clcircuit 35 9 2 6 0)
```

</details>

<details>
<summary>Cowgol</summary>

```cowgol
include "circuit.coh";
var result: int16;

# Configure output
result := ClCircuit(1, 9, 1, 0, 0);

# Send servo pulses
result := ClCircuit(35, 9, 2, 6, 0);
```

</details>

<details>
<summary>ACK Pascal</summary>

```pascal
{ In the declaration section }
function clcircuit(service, a, b, c, d: integer): integer; extern;

{ In the program body, with result declared as integer }
{ Configure output }
result := clcircuit(1, 9, 1, 0, 0);

{ Send servo pulses }
result := clcircuit(35, 9, 2, 6, 0);
```

</details>

## Wiring, native builds, and complete programs

- [Pico wiring and runnable programs](../pico-bmp-servo.md)
- [STM32 native servo bench](../stm32f030-gpio-motor.md)
