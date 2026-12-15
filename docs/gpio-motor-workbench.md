# GPIO and motor timing in Brickwright

Open **Circuit → Examples → CrispLib GPIO and motor timing**. Choose a
board and a language, then start Sim. On Uno, classic Nano, and 65C02,
wait for **PRESS** in the serial console. Press and hold the button until
**RELEASE** appears, then let go. The firmware requires three stable
samples for each transition.

The sequence lights the LED briefly at startup. After button release it
runs three 25% duty pulses, one 0% frame, and two full-duty frames before
turning the LED off. The motor moves forward, coasts, reverses, brakes
and coasts again. The H-bridge enable pin has a pull-down, and the motor
supply shares ground with the controller. [GPIO API](circuit-api/gpio.md) ·
[L293D API](circuit-api/l293d.md)

| Board | Button | LED | L293D EN1, IN1, IN2 | Program directory |
| --- | --- | --- | --- | --- |
| Uno R3 and classic Nano | D2 | D7 | D9, D4, D5 | [ATmega328P](../examples/circuit/atmega328p) |
| 65C02 with W65C22 | PB5 | PB3 | PB2, PB1, PB0 | [W65C22](../examples/circuit/via-gpio-peripherals) |

Both benches use an external pull-up on the button pin. The simulator
replay uses a separate phase output to change the button contact,
D3 on the AVR and PB4 on the VIA. The LED pulse uses the board timer.
Motor enable remains a separate GPIO output during the movement stages.
On 65C02, ACK EM BASIC and ACK Pascal use the G-Pascal VIA at
`$7FF0`. CrispBASIC, CrispLogo and Cowgol use Eater at `$6000`.

The Pico, Pico 2, STM32F030 and STM32G030 routes also appear on this
card. Their earlier programs retain their own GPIO timing. The STM32
schematics also include a servo.

## Build and edit the example

Each directory has `gpio-motor.bas`, `gpio-motor-ack.bas`,
`gpio-motor.lgo`, `gpio-motor.cow`, and `gpio-motor.p`. The programs
create a motor handle with `MotorBegin`, then use named forward,
reverse, brake and coast calls. They attempt to coast on an error after
initialization.

Use the [board build recipes](circuit-platforms.md) to set up the compiler
tools, then run the appropriate commands.

```sh
tools/build-atmega328p-circuit.sh /tmp/avr-gpio-motor gpio-motor
tools/build-atmega328p-ack-circuit.sh gpio-motor /tmp/avr-gpio-motor
tools/build-w65c22-gpio-peripherals.sh /tmp/via-gpio-motor gpio-motor
```

Open the matching Circuit example and paste its CrispBASIC source into
Code to edit it. Select **Export CrispLib firmware project…**, choose the
matching board's **GPIO, button, LED PWM and motor** recipe, and build
the ZIP. Load the firmware result back into the same circuit.
[Export and import instructions](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)

The [wired replayer](https://github.com/CrispStrobe/brickwright/blob/feat/crisplib-pico2-dedicated-i2c/scripts/verify-crisplib-via-firmware.mjs)
checks both directions, brake and coast, LED current and pulse width, a
held button, and timer faults during an LED pulse and forward motion.
Use its `--gallery` option for the native Circuit fixtures.
[Compiler inputs, firmware hashes, and replay results](../reports/gpio-motor-workbench-qualification.md)
