# GPIO and motor timing in CrispWright

Open **Circuit → Examples → CrispLib GPIO and motor timing**. Choose a
board and a language, then start Sim. Wait for **PRESS** in the
serial console. Press and hold the button until
**RELEASE** appears, then let go. The firmware requires three stable
samples for each transition.

After button release, the program drives three 25% duty pulses. The
STC89 program then moves on to the motor. The Uno, Nano, 65C02, micro:bit
V2 and Z80 programs also include a startup flash, one 0% frame, and two
full-duty frames. The motor moves forward, coasts, reverses, brakes
and coasts again. The H-bridge enable pin has a pull-down, and the motor
supply shares ground with the controller. [GPIO API](circuit-api/gpio.md) ·
[L293D API](circuit-api/l293d.md)

| Board | Button | LED | L293D EN1, IN1, IN2 | Program directory |
| --- | --- | --- | --- | --- |
| Uno R3 and classic Nano | D2 | D7 | D9, D4, D5 | [ATmega328P](../examples/circuit/atmega328p) |
| 65C02 with W65C22 | PB5 | PB3 | PB2, PB1, PB0 | [W65C22](../examples/circuit/via-gpio-peripherals) |
| micro:bit V2 | P0 | P1 | P8, P12, P16 | [micro:bit](../examples/circuit/microbit-v2) |
| STC89C52RC | P1.0 | P1.7 | P1.6 through an inverter, P1.4, P1.5 | [STC89](../examples/circuit/stc89) |
| Z80/CP/M | Buffer B3 | Latch Q3 | Latch Q2, Q1, Q0 | [Z80](../examples/circuit/z80-spi) |

The AVR and VIA benches use an external pull-up on the button pin. Their
simulator replay uses a separate phase output to change the button
contact, D3 on the AVR and PB4 on the VIA. The micro:bit, STC89 and
Z80 replays advance the button using the console prompts. The LED pulse uses the board timer.
Motor enable remains a separate GPIO output during the movement stages.
On 65C02, ACK EM BASIC and ACK Pascal use the G-Pascal VIA at
`$7FF0`. CrispBASIC, CrispLogo and Cowgol use Eater at `$6000`.

The STC89 board uses a 74HC04 gate and a pull-up on its enable line.
P1.6 high holds the bridge disabled during reset. The workbench provider
translates its logical motor enable to the inverted electrical signal.
On Z80, the motor and LED share port `0x40`. The provider preserves the
other part's bits on each latch write. The button reads from port `0x41`.
CrispLogo call overhead on CP/M adds time between the separately
issued motor commands and waits.

The Pico, Pico 2, STM32F030 and STM32G030 routes also appear on this
card. Their earlier programs retain their own GPIO timing. The STM32
schematics also include a servo.

## Build and edit the example

The five files use the stem `gpio-motor` on Uno, Nano, 65C02 and Z80.
Use `gpio-motor-workbench` on STC89 and micro:bit V2. The suffixes are
`.bas`, `-ack.bas`, `.lgo`, `.cow`, and `.p`. The programs
create a motor handle with `MotorBegin`, then use named forward,
reverse, brake and coast calls. They attempt to coast on an error after
initialization.

Use the [board build recipes](circuit-platforms.md) to set up the compiler
tools, then run the appropriate commands.

```sh
tools/build-atmega328p-circuit.sh /tmp/avr-gpio-motor gpio-motor
tools/build-atmega328p-ack-circuit.sh gpio-motor /tmp/avr-gpio-motor
tools/build-w65c22-gpio-peripherals.sh /tmp/via-gpio-motor gpio-motor
tools/build-microbit-v2-circuit.sh /tmp/microbit-gpio-motor gpio-motor-workbench
tools/build-stc89-circuit.sh /tmp/stc89-gpio-motor gpio-motor-workbench
tools/build-z80-circuit.sh gpio-motor /tmp/z80-gpio-motor
```

Open the matching Circuit example and paste its CrispBASIC source into
Code to edit it. Select **Export CrispLib firmware project…**, choose the
matching board's **GPIO, button, LED PWM and motor** recipe, and build
the ZIP. Load the firmware result back into the same circuit.
[Export and import instructions](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)

The [wired replayer](https://github.com/CrispStrobe/crispwright/blob/feat/crisplib-pico2-dedicated-i2c/scripts/verify-crisplib-via-firmware.mjs)
checks both directions, brake and coast, LED current and pulse width, a
held button, and timer faults during an LED pulse and forward motion.
Use its `--gallery` option for the native Circuit fixtures.
[Compiler inputs, firmware hashes, and replay results](../reports/gpio-motor-workbench-qualification.md)

The [micro:bit, STC89 and Z80 replay](https://github.com/CrispStrobe/crispwright/blob/feat/crisplib-pico2-dedicated-i2c/scripts/verify-crisplib-gpio-motor-wired.mjs)
measures LED current, PWM and both motor directions. It also checks
enable at reset, enable before direction changes, and motor inactivity
while the button is held. [Qualification results](../reports/gpio-motor-ten-boards-qualification.md)
