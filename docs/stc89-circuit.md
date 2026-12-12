# Named Circuit GPIO and L293D on STC89C52RC

ACK EM BASIC, CrispBASIC, Cowgol, and ACK Pascal use the same named
CrispLib GPIO, button, delay, and motor functions on this board. The native [STC89 provider](../c/ports/stc89/gpio-circuit.c)
uses Port 1 and Timer 0 at 22.1184 MHz. Logical pin numbers 0 through 7
mean P1.0 through P1.7. Input and input-with-pull-up both release the
quasi-bidirectional pin. Output mode starts low, and writing high releases
the pin with the chip's internal pull-up.

- [GPIO, timing, and button debounce API](circuit-api/gpio.md)
- [L293D motor API](circuit-api/l293d.md)

## Build

Choose the toolchains you want to use. `ACKDIR` points to an ACK toolchain
with the `stc89` platform, `CRISPBASIC` to the CrispBASIC CLI, and
`COWGOL_SOURCE` to the Cowgol checkout. CrispBASIC and Cowgol also use
`sdcc` on `PATH` or the executable in `SDCC`.

```sh
ACKDIR=/path/to/ack/staging CRISPBASIC=/path/to/crispbasic \
  COWGOL_SOURCE=/path/to/cowgol sh tools/build-stc89-circuit.sh /tmp/stc89-circuit
```

Each selected build writes `named-button-led.ihx` and `l293d.ihx`. The
ACK Pascal images go directly in the output directory. ACK EM BASIC,
CrispBASIC, and Cowgol use the `ack-basic`, `crispbasic`, and `cowgol`
subdirectories. The [example directory](../examples/circuit/stc89) has
the source programs for each language.

| Consumer | Button and LED flash | L293D flash | Qualified compiler |
| --- | ---: | ---: | --- |
| ACK EM BASIC | 6,490 B | 6,331 B | ACK `6db2abd2` |
| CrispBASIC | 7,995 B | 8,153 B | CrispBASIC `ff47fbfb`, SDCC |
| Cowgol | 7,434 B | 7,942 B | Cowgol `c69bbcdf`, SDCC |
| ACK Pascal | 6,197 B | 6,084 B | ACK `6db2abd2` |

Cowgol uses 163 bytes of auxiliary RAM for the button and LED, and 171
bytes for the motor. The SDCC link enforces 8 KiB flash and 256 bytes of
auxiliary RAM on top of the 256-byte internal RAM. [STC89C52RC specifications](https://www.stcmicro.com/STC/STC89C52RC.html)

## Wired simulation

For the button and LED, reuse the [pilot wiring](stc89-button-led.md#wiring).
A 2 ms press leaves the LED off. With the named API, five polls plus firmware overhead settle within
29 ms on the four replay images. The LED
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
board=/path/to/bw-board
emulator=/path/to/emu8051.js
for variant in . ack-basic crispbasic cowgol; do
  images="/tmp/stc89-circuit/$variant"
  node examples/circuit/stc89/replay.mjs "$board" "$emulator" \
    "$images/named-button-led.ihx" gpio || exit
  node examples/circuit/stc89/replay.mjs "$board" "$emulator" \
    "$images/l293d.ihx" motor || exit
done
```

The four consumer replays used the STC89 emulator image identified in the
[pilot receipt](stc89-button-led.md#simulator-result). The motor drive
intervals measured 258–264 ms forward, 269–275 ms reverse, and 125–129 ms
braking for requested intervals of 250, 260, and 120 ms. These timings
include the overhead of rearming Timer 0 and calling the named functions.

CrispLogo remains available through the hosted Circuit route. Its current
compact C89 emitter passes and returns `CValue` structs. SDCC's MCS-51 ABI
rejects those function signatures. A native route needs lowering that fits
both the ABI and the STC89C52RC memory budget.
