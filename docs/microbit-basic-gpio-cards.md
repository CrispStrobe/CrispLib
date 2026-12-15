# Basic GPIO examples on micro:bit V2

In a build from the [Brickwright qualification branch](https://github.com/CrispStrobe/brickwright/tree/feat/crisplib-pico2-dedicated-i2c), open **Circuit → Examples**. Select a lesson, **micro:bit**, and one of the five languages. The two button examples prompt for a press and a release in the serial console.

| Lesson | API | Pin | What to look for |
| --- | --- | --- | --- |
| Raw button input | [GPIO input](circuit-api/gpio.md#gpioinputpulluppin) | P0 | Read one press and release of an active-low button. |
| Digital LED output | [GPIO output](circuit-api/gpio.md#gpiowritepin-level) | P16 | Turn the LED on, off, and back on. It stays lit at the end. |
| Debounced button and LED | [ButtonDebounce](circuit-api/gpio.md#buttondebouncestate-level-samples) | P0 and P16 | Accept a new button state after three consecutive readings. The LED follows the stable state. |
| LED PWM | [LedPulse](circuit-api/led-pwm.md#ledpulsepin-duty-period-cycles) | P16 | Compare 25% and 75% duty at an 80 ms period. |
| LED PWM stop | [LedPulse](circuit-api/led-pwm.md#ledpulsepin-duty-period-cycles) | P16 | Send three pulses, then verify the LED stays off. |

The LED connects to P16 through a 330 Ω resistor. The button shorts P0
to ground when pressed and uses a 10 kΩ pull-up to 3.3 V. The debounced
lesson samples every 4 ms and sets the simulated button's bounce time to
12 ms. Preserve the state returned by `ButtonDebounce` between samples.
The low bit holds the current stable level.

On native firmware, `LedPulse` takes a cycle count and returns with the
pin low. On micro:bit V2, TIMER1 supplies the PWM clock and RTC0 supplies
foreground delays. The native **LED PWM · Stop** lesson checks that completion
behavior. The editable **Stop** diagnostic in Code repeats pulse trains
so you can exercise the editor's Stop control.

## Firmware sources

| Lesson | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| Raw button input | [BASIC](../examples/circuit/microbit-v2/gpio-input-ack.bas) | [BASIC](../examples/circuit/microbit-v2/gpio-input.bas) | [Logo](../examples/circuit/microbit-v2/gpio-input.lgo) | [Cowgol](../examples/circuit/microbit-v2/gpio-input.cow) | [Pascal](../examples/circuit/microbit-v2/gpio-input.p) |
| Digital LED output | [BASIC](../examples/circuit/microbit-v2/gpio-output-ack.bas) | [BASIC](../examples/circuit/microbit-v2/gpio-output.bas) | [Logo](../examples/circuit/microbit-v2/gpio-output.lgo) | [Cowgol](../examples/circuit/microbit-v2/gpio-output.cow) | [Pascal](../examples/circuit/microbit-v2/gpio-output.p) |
| Debounced button and LED | [BASIC](../examples/circuit/microbit-v2/gpio-ack.bas) | [BASIC](../examples/circuit/microbit-v2/gpio.bas) | [Logo](../examples/circuit/microbit-v2/gpio.lgo) | [Cowgol](../examples/circuit/microbit-v2/gpio.cow) | [Pascal](../examples/circuit/microbit-v2/gpio.p) |
| LED PWM | [BASIC](../examples/circuit/microbit-v2/pwm-ack.bas) | [BASIC](../examples/circuit/microbit-v2/pwm.bas) | [Logo](../examples/circuit/microbit-v2/pwm.lgo) | [Cowgol](../examples/circuit/microbit-v2/pwm.cow) | [Pascal](../examples/circuit/microbit-v2/pwm.p) |
| LED PWM stop | [BASIC](../examples/circuit/microbit-v2/pwm-stop-ack.bas) | [BASIC](../examples/circuit/microbit-v2/pwm-stop.bas) | [Logo](../examples/circuit/microbit-v2/pwm-stop.lgo) | [Cowgol](../examples/circuit/microbit-v2/pwm-stop.cow) | [Pascal](../examples/circuit/microbit-v2/pwm-stop.p) |

## Build and replay

Set up the [micro:bit V2 compilers](microbit-v2-circuit.md#build-and-replay).
Run the builder from CrispLib with the lesson name. It writes one Intel
HEX image in each configured language's output directory.

```sh
tools/build-microbit-v2-circuit.sh /tmp/microbit-pwm-stop pwm-stop
```

Run the verifier from Brickwright. It checks circuit signals and LED current
as the compiled program runs. For button lessons it also checks an open switch
connection. For output lessons it checks that breaking the LED connection
removes current while the pin continues driving.

```sh
node scripts/verify-crisplib-basic-gpio.mjs microbit-v2 pwm-stop /tmp/microbit-pwm-stop/crispbasic/pwm-stop.hex
node scripts/verify-crisplib-basic-gpio.mjs microbit-v2 pwm-stop /tmp/microbit-pwm-stop/pascal/pwm-stop.hex
```

From Code, select the board and lesson under **Export CrispLib firmware
project…** to build an edited CrispBASIC program and import it onto the same
circuit. [Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
