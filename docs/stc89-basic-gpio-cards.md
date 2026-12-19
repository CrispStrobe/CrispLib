# Basic GPIO examples on STC89C52RC

In a build from the [CrispWright qualification branch](https://github.com/CrispStrobe/crispwright/tree/feat/crisplib-pico2-dedicated-i2c), open **Circuit → Examples**. Select a lesson, **STC89**, and one of the five languages. The two button examples prompt for a press and a release in the serial console.

| Lesson | API | Pin | What to look for |
| --- | --- | --- | --- |
| Raw button input | [GPIO input](circuit-api/gpio.md#gpioinputpulluppin) | P1.0 (0) | Read one press and release of an active-low button. |
| Digital LED output | [GPIO output](circuit-api/gpio.md#gpiowritepin-level) | P1.7 (7) | Turn the LED on, off, and back on. It stays lit at the end. |
| Debounced button and LED | [ButtonDebounce](circuit-api/gpio.md#buttondebouncestate-level-samples) | P1.0 (0) and P1.7 (7) | Accept a new button state after three consecutive readings. The LED follows the stable state. |
| LED PWM | [LedPulse](circuit-api/led-pwm.md#ledpulsepin-duty-period-cycles) | P1.7 (7) | Compare 25% and 75% duty at an 80 ms period. |
| LED PWM stop | [LedPulse](circuit-api/led-pwm.md#ledpulsepin-duty-period-cycles) | P1.7 (7) | Send three pulses, then verify the LED stays off. |

The button connects P1.0 to ground when pressed. A 10 kΩ resistor pulls
it to 5 V when released. Configure the input with `GpioInputPullup(0)`.

P1.7 drives a 74HC04 inverter input. A high level on P1.7 makes the
inverter sink LED current through a 1 kΩ resistor. The inverter takes
the LED load off the STC89's weak pull-up. Configure the output with
`GpioOutput(7)`. A low level on P1.7 turns the LED off.

The debounce loop requests a 4 ms delay between reads. The Circuit
fixture configures 12 ms of simulated contact bounce. Preserve the state returned by `ButtonDebounce` between samples.
The low bit holds the current stable level.

On native firmware, `LedPulse` takes a cycle count and returns with the
pin low. The native **LED PWM · Stop** lesson checks that completion
behavior. The editable **Stop** diagnostic in Code repeats pulse trains
so you can exercise the editor's Stop control.

## Firmware sources

| Lesson | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| Raw button input | [BASIC](../examples/circuit/stc89/gpio-input-ack.bas) | [BASIC](../examples/circuit/stc89/gpio-input.bas) | [Logo](../examples/circuit/stc89/gpio-input.lgo) | [Cowgol](../examples/circuit/stc89/gpio-input.cow) | [Pascal](../examples/circuit/stc89/gpio-input.p) |
| Digital LED output | [BASIC](../examples/circuit/stc89/gpio-output-ack.bas) | [BASIC](../examples/circuit/stc89/gpio-output.bas) | [Logo](../examples/circuit/stc89/gpio-output.lgo) | [Cowgol](../examples/circuit/stc89/gpio-output.cow) | [Pascal](../examples/circuit/stc89/gpio-output.p) |
| Debounced button and LED | [BASIC](../examples/circuit/stc89/gpio-ack.bas) | [BASIC](../examples/circuit/stc89/gpio.bas) | [Logo](../examples/circuit/stc89/gpio.lgo) | [Cowgol](../examples/circuit/stc89/gpio.cow) | [Pascal](../examples/circuit/stc89/gpio.p) |
| LED PWM | [BASIC](../examples/circuit/stc89/pwm-ack.bas) | [BASIC](../examples/circuit/stc89/pwm.bas) | [Logo](../examples/circuit/stc89/pwm.lgo) | [Cowgol](../examples/circuit/stc89/pwm.cow) | [Pascal](../examples/circuit/stc89/pwm.p) |
| LED PWM stop | [BASIC](../examples/circuit/stc89/pwm-stop-ack.bas) | [BASIC](../examples/circuit/stc89/pwm-stop.bas) | [Logo](../examples/circuit/stc89/pwm-stop.lgo) | [Cowgol](../examples/circuit/stc89/pwm-stop.cow) | [Pascal](../examples/circuit/stc89/pwm-stop.p) |

## Build and replay

Set up the [STC89 compilers](stc89-circuit.md#build). The
builder writes Intel HEX files for the configured languages. Timer 0
provides the pulse delays at a 22.1184 MHz oscillator frequency.
The firmware owns Timer 0 and Port 1 for the duration of the program.

```sh
tools/build-stc89-circuit.sh /tmp/stc89-pwm-stop pwm-stop
```

Run the verifier from CrispWright. It checks circuit signals and LED current
as the compiled program runs. For button lessons it also checks an open switch
connection. For output lessons it checks that breaking the LED connection
removes current while the pin continues driving.

```sh
node scripts/verify-crisplib-basic-gpio.mjs stc89 pwm-stop /tmp/stc89-pwm-stop/crispbasic/pwm-stop.ihx
node scripts/verify-crisplib-basic-gpio.mjs stc89 pwm-stop /tmp/stc89-pwm-stop/pwm-stop.ihx
```

From Code, select the board and lesson under **Export CrispLib firmware
project…** to build an edited CrispBASIC program and import it onto the same
circuit. [Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
