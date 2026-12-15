# Basic GPIO examples on STM32F030 and STM32G030

In a build from the [Brickwright qualification branch](https://github.com/CrispStrobe/brickwright/tree/feat/crisplib-pico2-dedicated-i2c), open **Circuit → Examples**. Select a lesson, **STM32F030** or **STM32G030**, and one of the five languages. The two button examples prompt for a press and a release in the serial console.

| Lesson | API | Pin | What to look for |
| --- | --- | --- | --- |
| Raw button input | [GPIO input](circuit-api/gpio.md#gpioinputpulluppin) | PA2 | Read one press and release of an active-low button. |
| Digital LED output | [GPIO output](circuit-api/gpio.md#gpiowritepin-level) | PA7 | Turn the LED on, off, and back on. It stays lit at the end. |
| Debounced button and LED | [ButtonDebounce](circuit-api/gpio.md#buttondebouncestate-level-samples) | PA2 and PA7 | Accept a new button state after three consecutive readings. The LED follows the stable state. |
| LED PWM | [LedPulse](circuit-api/led-pwm.md#ledpulsepin-duty-period-cycles) | PA7 | Compare 25% and 75% duty at an 80 ms period. |
| LED PWM stop | [LedPulse](circuit-api/led-pwm.md#ledpulsepin-duty-period-cycles) | PA7 | Send three pulses, then verify the LED stays off. |

The LED connects to PA7 through a 1 kΩ resistor. The button shorts PA2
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
| Raw button input | [BASIC](../examples/circuit/stm32f030/gpio-input-ack.bas) | [BASIC](../examples/circuit/stm32f030/gpio-input.bas) | [Logo](../examples/circuit/stm32f030/gpio-input.lgo) | [Cowgol](../examples/circuit/stm32f030/gpio-input.cow) | [Pascal](../examples/circuit/stm32f030/gpio-input.p) |
| Digital LED output | [BASIC](../examples/circuit/stm32f030/gpio-output-ack.bas) | [BASIC](../examples/circuit/stm32f030/gpio-output.bas) | [Logo](../examples/circuit/stm32f030/gpio-output.lgo) | [Cowgol](../examples/circuit/stm32f030/gpio-output.cow) | [Pascal](../examples/circuit/stm32f030/gpio-output.p) |
| Debounced button and LED | [BASIC](../examples/circuit/stm32f030/gpio-ack.bas) | [BASIC](../examples/circuit/stm32f030/gpio.bas) | [Logo](../examples/circuit/stm32f030/gpio.lgo) | [Cowgol](../examples/circuit/stm32f030/gpio.cow) | [Pascal](../examples/circuit/stm32f030/gpio.p) |
| LED PWM | [BASIC](../examples/circuit/stm32f030/pwm-ack.bas) | [BASIC](../examples/circuit/stm32f030/pwm.bas) | [Logo](../examples/circuit/stm32f030/pwm.lgo) | [Cowgol](../examples/circuit/stm32f030/pwm.cow) | [Pascal](../examples/circuit/stm32f030/pwm.p) |
| LED PWM stop | [BASIC](../examples/circuit/stm32f030/pwm-stop-ack.bas) | [BASIC](../examples/circuit/stm32f030/pwm-stop.bas) | [Logo](../examples/circuit/stm32f030/pwm-stop.lgo) | [Cowgol](../examples/circuit/stm32f030/pwm-stop.cow) | [Pascal](../examples/circuit/stm32f030/pwm-stop.p) |

## Build and replay

Set up the [STM32 compilers](stm32-gpio-peripherals.md#build-and-replay).
Run the builder from CrispLib with your board and lesson.

```sh
tools/build-stm32f030-circuit.sh pwm-stop /tmp/f030-pwm-stop stm32f030
tools/build-stm32f030-circuit.sh pwm-stop /tmp/g030-pwm-stop stm32g030
```

Run the verifier from Brickwright. It checks circuit signals and LED current
as the compiled program runs. For button lessons it also checks an open switch
connection. For output lessons it checks that breaking the LED connection
removes current while the pin continues driving.

```sh
node scripts/verify-crisplib-basic-gpio.mjs stm32f030 pwm-stop /tmp/f030-pwm-stop/crispbasic.bin
node scripts/verify-crisplib-basic-gpio.mjs stm32g030 pwm-stop /tmp/g030-pwm-stop/crispbasic.bin
```

From Code, select the board and lesson under **Export CrispLib firmware
project…** to build an edited CrispBASIC program and import it onto the same
circuit. [Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
