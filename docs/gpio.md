# GPIO button and DC motor control

Compile [gpio.c](../c/core/gpio.c) with `-std=c89 -Iinclude` and include
`<crisp/gpio.h>`. Both functions use scalar integers and caller-owned state.
The application owns the GPIO pins and the sampling clock.

## Debounce a button

Pass the current logical level, inverting it first for a button with an
active-low pull-up. Start the state at the initial stable level, 0 or 1.
Poll at a fixed interval. Three samples at 10 ms intervals accept a change
after 20 to 30 ms, depending on when the contact changes relative to the poll.
A sample at the stable level discards the pending change.

```c
state = crisp_gpio_debounce(state, raw_level, 3);
if (state >= 0)
    led_level = state % 2;
```

Use a separate state per button. The threshold is 1 through 255. Reset the
state to its stable bit before changing the threshold. Invalid state, level or
threshold returns −1. Keep the previous state if the caller needs to recover
from invalid input.

## Drive one L293D-style H-bridge channel

`crisp_motor_levels(command)` returns a three-bit word whose bits 2, 1
and 0 are EN, IN1 and IN2. An invalid command returns −1.

| Command | EN | IN1 | IN2 |
| --- | --- | --- | --- |
| 0, coast | 0 | 0 | 0 |
| 1, forward | 1 | 1 | 0 |
| 2, reverse | 1 | 0 | 1 |
| 3, brake low | 1 | 0 | 0 |

Validate the command before writing pins. Drive EN low, apply the two input
levels, then raise EN only for a drive or brake command. Use distinct GPIO
outputs and keep EN low during startup and reset on physical hardware.
Forward means the bridge drives OUT1 high relative to OUT2. Reversing the
motor leads reverses the shaft direction. The pin levels follow Section 8.4
of the [TI L293/L293D datasheet](https://www.ti.com/lit/ds/symlink/l293d.pdf).

## Convert a PWM duty to high time

`crisp_gpio_pwm_on_ms(period_ms, duty_percent)` returns whole milliseconds
for a period from 1 to 32,767 ms and a duty from 0 to 100 percent. It rounds
to the nearest millisecond, with half milliseconds rounded up. At a 20 ms
period, 25% gives 5 ms high and 75% gives 15 ms high. Short periods can
round to a steady low or steady high. An invalid argument returns −1.

The [BBC BASIC PWM binding](../bindings/basic/gpio-pwm.bas) provides
`FNclpwmon(period%, duty%)` and
`PROCclpwm(pin%, duty%, period%, cycles%)`. Configure the pin as a digital
output. The procedure starts each software PWM period high for the rounded
time and holds it low for the remainder. Zero and full effective duty hold
one steady level for the requested duration. The procedure leaves the pin
low when it completes. Pass a positive cycle count and a total duration
of at most 32,767 ms. The host can impose tighter run limits. Timing is in
the host's simulation clock at 1 ms resolution.

## CrispBASIC

Append [gpio-debounce.bas](../bindings/basic/gpio-debounce.bas) or
[gpio-motor.bas](../bindings/basic/gpio-motor.bas) after the program's
`END`. Call `FNcldebounce(state%, level%, samples%)` with integer inputs.
`FNclmotorlevels(command%)` gives the same bit word as C.
`PROCclmotor(enable%, inA%, inB%, command%)` applies the sequence through
the host's digital GPIO. Configure all three pins as outputs first.

In Brickwright, select **Debounce a button and drive an LED** for the Pico
button circuit or **Drive, coast and brake a DC motor** for the Uno zoetrope
circuit. Both examples select CrispBASIC with **Connect Circuit** enabled.
The Pico reads GP3 and drives GP15. The Uno uses D9 for enable and D4/D5
for the bridge inputs.

The **Change DC motor speed with PWM** lesson uses the same Uno zoetrope
circuit. D4 and D5 hold the forward direction while the binding switches
the D9 enable input. The first train uses 25% duty and the second uses 75%,
both at a 20 ms period. The low interval puts the bridge in coast mode.

The native C fixture exercises debounce, the motor truth table and every
PWM period/duty pair. The Brickwright fixtures check electrical and
mechanical outputs, including pulse widths, steady 0% and 100% duty, and
Stop cleanup. Hardware-timer PWM, physical board replay and the other
language bindings are tracked in the
[peripheral plan](../PLAN.md#circuit-peripherals-for-the-five-language-consumers).
