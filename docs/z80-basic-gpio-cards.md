# Basic GPIO examples on Z80/CP/M

In a build from the [CrispWright qualification branch](https://github.com/CrispStrobe/crispwright/tree/feat/crisplib-pico2-dedicated-i2c), open **Circuit → Examples**. Select a lesson, **Z80**, and one of the five languages. The two button examples prompt for a press and a release in the serial console.

| Lesson | API | Pin | What to look for |
| --- | --- | --- | --- |
| Raw button input | [GPIO input](circuit-api/gpio.md#gpioinputpin) | B3 (13) | Read one press and release of an active-low button. |
| Digital LED output | [GPIO output](circuit-api/gpio.md#gpiowritepin-level) | Q0 (8) | Turn the LED on, off, and back on. It stays lit at the end. |
| Debounced button and LED | [ButtonDebounce](circuit-api/gpio.md#buttondebouncestate-level-samples) | B3 (13) and Q0 (8) | Accept a new button state after three consecutive readings. The LED follows the stable state. |
| LED PWM | [LedPulse](circuit-api/led-pwm.md#ledpulsepin-duty-period-cycles) | Q0 (8) | Compare 25% and 75% duty at an 80 ms period. |
| LED PWM stop | [LedPulse](circuit-api/led-pwm.md#ledpulsepin-duty-period-cycles) | Q0 (8) | Send three pulses, then verify the LED stays off. |

The button connects input-buffer bit B3 to ground when pressed. A 10 kΩ
resistor pulls it to 5 V when released. Configure the input with
`GpioInput(13)`. The buffer is read at I/O port `0x41`.

Latch output Q0 drives the LED through a 1 kΩ resistor. Configure it
with `GpioOutput(8)`. This firmware owns the latch at I/O port `0x40`.
`GpioRead(8)` reports the last commanded output level. The wired replay
checks the electrical pin and LED current independently.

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
| Raw button input | [BASIC](../examples/circuit/z80-spi/gpio-input-ack.bas) | [BASIC](../examples/circuit/z80-spi/gpio-input.bas) | [Logo](../examples/circuit/z80-spi/gpio-input.lgo) | [Cowgol](../examples/circuit/z80-spi/gpio-input.cow) | [Pascal](../examples/circuit/z80-spi/gpio-input.p) |
| Digital LED output | [BASIC](../examples/circuit/z80-spi/gpio-output-ack.bas) | [BASIC](../examples/circuit/z80-spi/gpio-output.bas) | [Logo](../examples/circuit/z80-spi/gpio-output.lgo) | [Cowgol](../examples/circuit/z80-spi/gpio-output.cow) | [Pascal](../examples/circuit/z80-spi/gpio-output.p) |
| Debounced button and LED | [BASIC](../examples/circuit/z80-spi/gpio-ack.bas) | [BASIC](../examples/circuit/z80-spi/gpio.bas) | [Logo](../examples/circuit/z80-spi/gpio.lgo) | [Cowgol](../examples/circuit/z80-spi/gpio.cow) | [Pascal](../examples/circuit/z80-spi/gpio.p) |
| LED PWM | [BASIC](../examples/circuit/z80-spi/pwm-ack.bas) | [BASIC](../examples/circuit/z80-spi/pwm.bas) | [Logo](../examples/circuit/z80-spi/pwm.lgo) | [Cowgol](../examples/circuit/z80-spi/pwm.cow) | [Pascal](../examples/circuit/z80-spi/pwm.p) |
| LED PWM stop | [BASIC](../examples/circuit/z80-spi/pwm-stop-ack.bas) | [BASIC](../examples/circuit/z80-spi/pwm-stop.bas) | [Logo](../examples/circuit/z80-spi/pwm-stop.lgo) | [Cowgol](../examples/circuit/z80-spi/pwm-stop.cow) | [Pascal](../examples/circuit/z80-spi/pwm-stop.p) |

## Build and replay

Set up the [CP/M compilers](z80-spi-sensors.md#build-and-replay). The
builder writes one COM file per language. The software PWM delay uses
the Z80 clock at 7.3728 MHz. The time spent executing the code between
delays adds a small amount to the requested pulse timing.

```sh
tools/build-z80-circuit.sh pwm-stop /tmp/z80-pwm-stop
```

Run the verifier from CrispWright. It checks circuit signals and LED current
as the compiled program runs. For button lessons it also checks an open switch
connection. For output lessons it checks that breaking the LED connection
removes current while the pin continues driving.

```sh
node scripts/verify-crisplib-basic-gpio.mjs z80 pwm-stop /tmp/z80-pwm-stop/crispbasic.com
node scripts/verify-crisplib-basic-gpio.mjs z80 pwm-stop /tmp/z80-pwm-stop/pascal.com
```

From Code, select the board and lesson under **Export CrispLib firmware
project…** to build an edited CrispBASIC program and import it onto the same
circuit. [Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
