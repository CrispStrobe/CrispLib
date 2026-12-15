# Basic GPIO examples on Uno R3 and classic Nano

In a build from the [Brickwright qualification branch](https://github.com/CrispStrobe/brickwright/tree/feat/crisplib-pico2-dedicated-i2c), open **Circuit → Examples**. Select a lesson, **Uno** or **Nano**, and one of the five languages. The two button examples prompt for a press and a release in the serial console.

| Lesson | API | Pin | What to look for |
| --- | --- | --- | --- |
| Raw button input | [GPIO input](circuit-api/gpio.md#gpioinputpulluppin) | D2 | Read one press and release of an active-low button. |
| Digital LED output | [GPIO output](circuit-api/gpio.md#gpiowritepin-level) | D7 | Turn the LED on, off, and back on. It stays lit at the end. |
| Debounced button and LED | [ButtonDebounce](circuit-api/gpio.md#buttondebouncestate-level-samples) | D2 and D7 | Accept a new button state after three consecutive readings. The LED follows the stable state. |
| LED PWM | [LedPulse](circuit-api/led-pwm.md#ledpulsepin-duty-period-cycles) | D7 | Compare 25% and 75% duty at an 80 ms period. |
| LED PWM stop | [LedPulse](circuit-api/led-pwm.md#ledpulsepin-duty-period-cycles) | D7 | Send three pulses, then verify the LED stays off. |

The LED connects to D7 through a 1 kΩ resistor. The button shorts D2
to ground when pressed and uses a 10 kΩ pull-up to 5 V. The debounced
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
| Raw button input | [BASIC](../examples/circuit/atmega328p/gpio-input-ack.bas) | [BASIC](../examples/circuit/atmega328p/gpio-input.bas) | [Logo](../examples/circuit/atmega328p/gpio-input.lgo) | [Cowgol](../examples/circuit/atmega328p/gpio-input.cow) | [Pascal](../examples/circuit/atmega328p/gpio-input.p) |
| Digital LED output | [BASIC](../examples/circuit/atmega328p/gpio-output-ack.bas) | [BASIC](../examples/circuit/atmega328p/gpio-output.bas) | [Logo](../examples/circuit/atmega328p/gpio-output.lgo) | [Cowgol](../examples/circuit/atmega328p/gpio-output.cow) | [Pascal](../examples/circuit/atmega328p/gpio-output.p) |
| Debounced button and LED | [BASIC](../examples/circuit/atmega328p/gpio-ack.bas) | [BASIC](../examples/circuit/atmega328p/gpio.bas) | [Logo](../examples/circuit/atmega328p/gpio.lgo) | [Cowgol](../examples/circuit/atmega328p/gpio.cow) | [Pascal](../examples/circuit/atmega328p/gpio.p) |
| LED PWM | [BASIC](../examples/circuit/atmega328p/pwm-ack.bas) | [BASIC](../examples/circuit/atmega328p/pwm.bas) | [Logo](../examples/circuit/atmega328p/pwm.lgo) | [Cowgol](../examples/circuit/atmega328p/pwm.cow) | [Pascal](../examples/circuit/atmega328p/pwm.p) |
| LED PWM stop | [BASIC](../examples/circuit/atmega328p/pwm-stop-ack.bas) | [BASIC](../examples/circuit/atmega328p/pwm-stop.bas) | [Logo](../examples/circuit/atmega328p/pwm-stop.lgo) | [Cowgol](../examples/circuit/atmega328p/pwm-stop.cow) | [Pascal](../examples/circuit/atmega328p/pwm-stop.p) |

## Build and replay

Set up the [AVR compilers](atmega328p-spi-sensors.md#build-and-replay).
Run both builders from CrispLib to produce five Intel HEX images. Uno R3
and classic Nano share the 16 MHz ATmega328P firmware.

```sh
tools/build-atmega328p-circuit.sh /tmp/avr-pwm-stop pwm-stop
tools/build-atmega328p-ack-circuit.sh pwm-stop /tmp/avr-pwm-stop
```

Run the verifier from Brickwright. It checks circuit signals and LED current
as the compiled program runs. For button lessons it also checks an open switch
connection. For output lessons it checks that breaking the LED connection
removes current while the pin continues driving.

```sh
node scripts/verify-crisplib-basic-gpio.mjs uno pwm-stop /tmp/avr-pwm-stop/crispbasic.hex
node scripts/verify-crisplib-basic-gpio.mjs nano pwm-stop /tmp/avr-pwm-stop/ack-pascal.hex
```

From Code, select the board and lesson under **Export CrispLib firmware
project…** to build an edited CrispBASIC program and import it onto the same
circuit. [Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
