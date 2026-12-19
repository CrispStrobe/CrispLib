# Basic GPIO examples on Pico and Pico 2

In a build from the [CrispWright qualification branch](https://github.com/CrispStrobe/crispwright/tree/feat/crisplib-pico2-dedicated-i2c), open **Circuit → Examples**. Select a lesson, **Pico** or **Pico 2**, and one of the five languages. The two button examples prompt for a press and a release in the serial console.

| Lesson | API | Pin | What to look for |
| --- | --- | --- | --- |
| Raw button input | [GPIO input](circuit-api/gpio.md#gpioinputpulluppin) | GP2 | Read one press and release of an active-low button. |
| Digital LED output | [GPIO output](circuit-api/gpio.md#gpiowritepin-level) | GP13 | Turn the LED on, off, and back on. It stays lit at the end. |
| Debounced button and LED | [ButtonDebounce](circuit-api/gpio.md#buttondebouncestate-level-samples) | GP2 and GP13 | Accept a new button state after three consecutive readings. The LED follows the stable state. |
| LED PWM | [LedPulse](circuit-api/led-pwm.md#ledpulsepin-duty-period-cycles) | GP13 | Compare 25% and 75% duty at an 80 ms period. |
| LED PWM stop | [LedPulse](circuit-api/led-pwm.md#ledpulsepin-duty-period-cycles) | GP13 | Send three pulses, then verify the LED stays off. |

The LED connects to GP13 through a 1 kΩ resistor. The button shorts GP2
to ground when pressed and uses a 10 kΩ pull-up to 3.3 V. The debounced
lesson samples every 4 ms and sets the simulated button's bounce time to
12 ms. Preserve the state returned by `ButtonDebounce` between samples.
The low bit holds the current stable level.

On native firmware, `LedPulse` takes a cycle count and returns with the
pin low. The native **LED PWM · Stop** lesson checks that completion
behavior. The editable **Stop** diagnostic in Code repeats pulse trains
so you can exercise the editor's Stop control.

## Firmware sources

| Lesson | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| Raw button input | [BASIC](../examples/circuit/pico-i2c/gpio-input-ack.bas) | [BASIC](../examples/circuit/pico-i2c/gpio-input.bas) | [Logo](../examples/circuit/pico-i2c/gpio-input.lgo) | [Cowgol](../examples/circuit/pico-i2c/gpio-input.cow) | [Pascal](../examples/circuit/pico-i2c/gpio-input.p) |
| Digital LED output | [BASIC](../examples/circuit/pico-i2c/gpio-output-ack.bas) | [BASIC](../examples/circuit/pico-i2c/gpio-output.bas) | [Logo](../examples/circuit/pico-i2c/gpio-output.lgo) | [Cowgol](../examples/circuit/pico-i2c/gpio-output.cow) | [Pascal](../examples/circuit/pico-i2c/gpio-output.p) |
| Debounced button and LED | [BASIC](../examples/circuit/pico-i2c/gpio-ack.bas) | [BASIC](../examples/circuit/pico-i2c/gpio.bas) | [Logo](../examples/circuit/pico-i2c/gpio.lgo) | [Cowgol](../examples/circuit/pico-i2c/gpio.cow) | [Pascal](../examples/circuit/pico-i2c/gpio.p) |
| LED PWM | [BASIC](../examples/circuit/pico-i2c/pwm-ack.bas) | [BASIC](../examples/circuit/pico-i2c/pwm.bas) | [Logo](../examples/circuit/pico-i2c/pwm.lgo) | [Cowgol](../examples/circuit/pico-i2c/pwm.cow) | [Pascal](../examples/circuit/pico-i2c/pwm.p) |
| LED PWM stop | [BASIC](../examples/circuit/pico-i2c/pwm-stop-ack.bas) | [BASIC](../examples/circuit/pico-i2c/pwm-stop.bas) | [Logo](../examples/circuit/pico-i2c/pwm-stop.lgo) | [Cowgol](../examples/circuit/pico-i2c/pwm-stop.cow) | [Pascal](../examples/circuit/pico-i2c/pwm-stop.p) |

## Build and replay

Set up the [Pico SDK and compilers](pico-gpio-peripherals.md#build-and-replay).
Run the builder from CrispLib with your board and lesson.

```sh
tools/build-pico-circuit.sh pwm-stop /tmp/pico-pwm-stop pico
tools/build-pico-circuit.sh pwm-stop /tmp/pico2-pwm-stop pico2
```

Run the verifier from CrispWright. It checks circuit signals and LED current
as the compiled program runs. For button lessons it also checks an open switch
connection. For output lessons it checks that breaking the LED connection
removes current while the pin continues driving.

```sh
node scripts/verify-crisplib-pico-basic-gpio.mjs pico pwm-stop /tmp/pico-pwm-stop/crispbasic.uf2
node scripts/verify-crisplib-pico-basic-gpio.mjs pico2 pwm-stop /tmp/pico2-pwm-stop/crispbasic.elf
```

From Code, select the board and lesson under **Export CrispLib firmware
project…** to build an edited CrispBASIC program and import it onto the same
circuit. [Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
