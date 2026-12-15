# RC servo on 65C02 and Z80/CP/M

In Brickwright, open **Circuit → Examples → CrispLib RC servo**. Choose
**65C02** or **Z80** and a language, then start the simulation. The program
moves the servo toward the low endpoint, then back toward the high endpoint.

| Board | Signal | CrispLib pin | Timing |
| --- | --- | --- | --- |
| 65C02 with W65C22 | VIA PB0 | 8 | Timer 1 at 1 MHz |
| Z80/CP/M | 74HC374 Q0, I/O port `0x40` | 8 | Calibrated delay loop at 7.3728 MHz |

Connect the servo's power lead to the fixture's 5 V supply and its ground
to the controller's ground. The 65C02 firmware uses the W65C22 at
`$6000` on Eater and `$7FF0` on the ACK G-Pascal profile. The Z80 board
uses the latch at port `0x40`. Its reference circuit includes the input
buffer at port `0x41`. This example leaves the buffer idle.

[ServoPulse(pin, pulse, frames)](circuit-api/servo.md#servopulsepin-pulse-frames)
configures the output and sends a finite train. Request a high time of 1 or
2 milliseconds and 1 through 1,000 frames. A successful call holds the
signal low after its last 20 ms frame. The lesson sends twelve frames of
each width and checks that invalid arguments return `-1`. The W65C22
provider also returns `-2` and drives low if Timer 1 stops reporting ticks.

The same sources build on both boards.

| ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- |
| [BASIC](../examples/circuit/retro-servo/servo-ack.bas) | [BASIC](../examples/circuit/retro-servo/servo.bas) | [Logo](../examples/circuit/retro-servo/servo.lgo) | [Cowgol](../examples/circuit/retro-servo/servo.cow) | [Pascal](../examples/circuit/retro-servo/servo.p) |

## Build and replay

Set up the [65C02 toolchain](w65c22-i2c.md#build-and-replay) or the
[Z80 toolchain](z80-spi-sensors.md#build-and-replay). For a CrispBASIC edit,
choose **Code → … → Export CrispLib firmware project…** with the servo
circuit open. Build the archive, then import the result onto the same
circuit. [Firmware ZIP and import workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)

```sh
tools/build-w65c22-gpio-peripherals.sh /tmp/via-servo servo
tools/build-z80-circuit.sh servo /tmp/z80-servo
```

With Brickwright's pinned packages installed, run the wired simulator replay.
Use `gpascal` for the ACK ROMs and `eater` for the other three 65C02 images.

```sh
node scripts/verify-crisplib-retro-servo.mjs gpascal /tmp/via-servo/ack-basic.rom
node scripts/verify-crisplib-retro-servo.mjs eater /tmp/via-servo/crispbasic.rom
node scripts/verify-crisplib-retro-servo.mjs z80 /tmp/z80-servo/crispbasic.com
```

The test checks two cold boots and one disconnected signal. It measures
pulse width, frame period, shaft movement, and the final low state. On the
W65C22, the replay also stalls Timer 1 and checks that the output goes low.
[Brickwright simulator evidence](https://github.com/CrispStrobe/brickwright/blob/feat/crisplib-pico2-dedicated-i2c/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#rc-servo-on-65c02-and-z80cpm)
