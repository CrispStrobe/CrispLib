# Basic GPIO examples on 65C02 with W65C22

In a build from the [CrispWright qualification branch](https://github.com/CrispStrobe/crispwright/tree/feat/crisplib-pico2-dedicated-i2c), open **Circuit → Examples**. Select a lesson, **6502 Breadboard**, and one of the five languages. The two button examples prompt for a press and a release in the serial console.

| Lesson | API | Pin | What to look for |
| --- | --- | --- | --- |
| Raw button input | [GPIO input](circuit-api/gpio.md#gpioinputpin) | PB5 (13) | Read one press and release of an active-low button. |
| Digital LED output | [GPIO output](circuit-api/gpio.md#gpiowritepin-level) | PB3 (11) | Turn the LED on, off, and back on. It stays lit at the end. |
| Debounced button and LED | [ButtonDebounce](circuit-api/gpio.md#buttondebouncestate-level-samples) | PB5 (13) and PB3 (11) | Accept a new button state after three consecutive readings. The LED follows the stable state. |
| LED PWM | [LedPulse](circuit-api/led-pwm.md#ledpulsepin-duty-period-cycles) | PB3 (11) | Compare 25% and 75% duty at an 80 ms period. |
| LED PWM stop | [LedPulse](circuit-api/led-pwm.md#ledpulsepin-duty-period-cycles) | PB3 (11) | Send three pulses, then verify the LED stays off. |

The LED connects to PB3 through a 1 kΩ resistor. The button shorts PB5
to ground when pressed. Connect a 10 kΩ pull-up from PB5 to 5 V and use
`GpioInput(13)` to configure the VIA pin. The W65C22 uses the external
resistor for the released state.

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
| Raw button input | [BASIC](../examples/circuit/via-gpio-peripherals/gpio-input-ack.bas) | [BASIC](../examples/circuit/via-gpio-peripherals/gpio-input.bas) | [Logo](../examples/circuit/via-gpio-peripherals/gpio-input.lgo) | [Cowgol](../examples/circuit/via-gpio-peripherals/gpio-input.cow) | [Pascal](../examples/circuit/via-gpio-peripherals/gpio-input.p) |
| Digital LED output | [BASIC](../examples/circuit/via-gpio-peripherals/gpio-output-ack.bas) | [BASIC](../examples/circuit/via-gpio-peripherals/gpio-output.bas) | [Logo](../examples/circuit/via-gpio-peripherals/gpio-output.lgo) | [Cowgol](../examples/circuit/via-gpio-peripherals/gpio-output.cow) | [Pascal](../examples/circuit/via-gpio-peripherals/gpio-output.p) |
| Debounced button and LED | [BASIC](../examples/circuit/via-gpio-peripherals/gpio-ack.bas) | [BASIC](../examples/circuit/via-gpio-peripherals/gpio.bas) | [Logo](../examples/circuit/via-gpio-peripherals/gpio.lgo) | [Cowgol](../examples/circuit/via-gpio-peripherals/gpio.cow) | [Pascal](../examples/circuit/via-gpio-peripherals/gpio.p) |
| LED PWM | [BASIC](../examples/circuit/via-gpio-peripherals/pwm-ack.bas) | [BASIC](../examples/circuit/via-gpio-peripherals/pwm.bas) | [Logo](../examples/circuit/via-gpio-peripherals/pwm.lgo) | [Cowgol](../examples/circuit/via-gpio-peripherals/pwm.cow) | [Pascal](../examples/circuit/via-gpio-peripherals/pwm.p) |
| LED PWM stop | [BASIC](../examples/circuit/via-gpio-peripherals/pwm-stop-ack.bas) | [BASIC](../examples/circuit/via-gpio-peripherals/pwm-stop.bas) | [Logo](../examples/circuit/via-gpio-peripherals/pwm-stop.lgo) | [Cowgol](../examples/circuit/via-gpio-peripherals/pwm-stop.cow) | [Pascal](../examples/circuit/via-gpio-peripherals/pwm-stop.p) |

## Build and replay

Set up the [65C02 compilers](w65c22-i2c.md#build-and-replay). The builder
writes five 32 KiB ROMs. CrispWright selects the G-Pascal memory map
for ACK EM BASIC and ACK Pascal and the Eater memory map for CrispBASIC,
CrispLogo, and Cowgol. The library uses the same port B pins on both maps.
Timer 1 supplies millisecond delays at 1 MHz. PWM uses those delays and
includes the small amount of CPU time needed to re-arm the timer.

```sh
tools/build-w65c22-gpio-peripherals.sh /tmp/via-pwm-stop pwm-stop
```

Run the verifier from CrispWright. It checks circuit signals and LED current
as the compiled program runs. For button lessons it also checks an open switch
connection. For output lessons it checks that breaking the LED connection
removes current while the pin continues driving.

```sh
node scripts/verify-crisplib-basic-gpio.mjs eater pwm-stop /tmp/via-pwm-stop/crispbasic.rom
node scripts/verify-crisplib-basic-gpio.mjs gpascal pwm-stop /tmp/via-pwm-stop/pascal.rom
```

From Code, select the board and lesson under **Export CrispLib firmware
project…** to build an edited CrispBASIC program and import it onto the same
circuit. [Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
