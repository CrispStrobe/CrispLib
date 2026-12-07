# LED PWM

Apply finite software PWM to a configured output. One call emits a whole pulse train and finishes with the pin low.

## Function reference

| Function | Operation ID | Arguments | Definition and return value |
| --- | ---: | --- | --- |
| Configure output | `1` | `pin, mode` | Set mode 1 for an initially low output. Returns 0. |
| Send PWM | `6` | `pin, duty, period, cycles` | Duty is 0–100 percent, period is in milliseconds, and cycles is positive. Maximum duration is 32,767 ms on the compact GPIO provider. High time rounds to the nearest millisecond. Returns 0. The C helper `crisp_gpio_pwm_on_ms(period, duty)` returns the rounded duration or −1. |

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
10 REM Configure output
20 OP%=1: A%=13: B%=1: C%=0: D%=0
30 CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)

40 REM Send PWM
50 OP%=6: A%=13: B%=50: C%=20: D%=20
60 CALL clbcircuit(OP%,A%,B%,C%,D%,RESULT%)
70 END
```

</details>

<details>
<summary>CrispBASIC</summary>

```basic
REM Configure output
result% = FNclcircuit(1, 13, 1, 0, 0)

REM Send PWM
result% = FNclcircuit(6, 13, 50, 20, 20)
```

</details>

<details>
<summary>CrispLogo</summary>

```logo
; Configure output
make "result (clcircuit 1 13 1 0 0)

; Send PWM
make "result (clcircuit 6 13 50 20 20)
```

</details>

<details>
<summary>Cowgol</summary>

```cowgol
include "circuit.coh";
var result: int16;

# Configure output
result := ClCircuit(1, 13, 1, 0, 0);

# Send PWM
result := ClCircuit(6, 13, 50, 20, 20);
```

</details>

<details>
<summary>ACK Pascal</summary>

```pascal
{ In the declaration section }
function clcircuit(service, a, b, c, d: integer): integer; extern;

{ In the program body, with result declared as integer }
{ Configure output }
result := clcircuit(1, 13, 1, 0, 0);

{ Send PWM }
result := clcircuit(6, 13, 50, 20, 20);
```

</details>

## Wiring, native builds, and complete programs

- [PWM rounding and CrispBASIC functions](../gpio.md#convert-a-pwm-duty-to-high-time)
- [Pico GPIO calls](../pico-gpio-motor.md#gpio-calls)
