# Named Circuit GPIO and L293D on STC89C52RC

The ACK Pascal examples use the same named CrispLib GPIO, button, delay
and motor functions as the other boards. The native [STC89 provider](../c/ports/stc89/gpio-circuit.c)
uses Port 1 and Timer 0 at 22.1184 MHz. Logical pin numbers 0 through 7
mean P1.0 through P1.7. Input and input-with-pull-up both release the
quasi-bidirectional pin. Output mode starts low, and writing high releases
the pin with the chip's internal pull-up.

- [GPIO, timing, and button debounce API](circuit-api/gpio.md)
- [L293D motor API](circuit-api/l293d.md)

## Build

Use an ACK toolchain with the `stc89` platform installed.

```sh
ACKDIR=/path/to/ack/staging sh tools/build-stc89-circuit.sh /tmp/stc89-circuit
```

This produces `named-button-led.ihx` and `l293d.ihx`. See the
[button and LED source](../examples/circuit/stc89/named-button-led.p) and
[motor source](../examples/circuit/stc89/l293d.p).

## Wired simulation

For the button and LED, reuse the [pilot wiring](stc89-button-led.md#wiring).
A 2 ms press leaves the LED off. With the named API, five polls plus
firmware overhead settle within 27 ms on the replay fixture. The LED
draws 8.871 mA while held and returns to 0 mA after release.

For the simulated H-bridge, connect P1.6 to EN1, P1.4 to IN1 and P1.5 to
IN2. Keep the second channel disabled. The processor's Port 1 starts
high on reset, and the example establishes a coast state once it begins.
This fixture qualifies simulator behavior. A physical design needs
its own reset-time enable control and electrical qualification.

The wired replay observes enable low while changing direction, forward
and reverse motor motion, brake, and coast. It checks enable release
when simulated power is stopped. The program itself also calls
`ClMotorCoast` on both successful completion and errors after setup.

```sh
node examples/circuit/stc89/replay.mjs /path/to/bw-board /path/to/emu8051.js \
  /tmp/stc89-circuit/named-button-led.ihx gpio
node examples/circuit/stc89/replay.mjs /path/to/bw-board /path/to/emu8051.js \
  /tmp/stc89-circuit/l293d.ihx motor
```

The current runs use ACK `1f67e15f3` and the STC89 emulator image
identified in the [pilot receipt](stc89-button-led.md#simulator-result).
The named provider currently qualifies ACK Pascal on this profile.
