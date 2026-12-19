# Named Circuit GPIO and L293D on STC89C52RC

ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, and ACK Pascal use the same named
CrispLib GPIO, button, delay, and motor functions on this board. The native [STC89 provider](../c/ports/stc89/gpio-circuit.c)
uses Port 1 and Timer 0 at 22.1184 MHz. Logical pin numbers 0 through 7
mean P1.0 through P1.7. Input and input-with-pull-up both release the
quasi-bidirectional pin. Output mode starts low, and writing high releases
the pin with the chip's internal pull-up.

- [GPIO, timing, and button debounce API](circuit-api/gpio.md)
- [L293D motor API](circuit-api/l293d.md)

[Standalone button, LED, and PWM cards](stc89-basic-gpio-cards.md)

## Build

Choose the toolchains you want to use. `ACKDIR` points to an ACK toolchain
with the `stc89` platform, `CRISPBASIC` to the CrispBASIC CLI, `LOGOC`
to a CrispLogo compiler with the MCS-51 target, and `COWGOL_SOURCE` to the
Cowgol checkout. CrispBASIC, CrispLogo, and Cowgol also use `sdcc` on
`PATH` or the executable in `SDCC`.

```sh
ACKDIR=/path/to/ack/staging CRISPBASIC=/path/to/crispbasic \
  LOGOC=/path/to/logoc COWGOL_SOURCE=/path/to/cowgol \
  sh tools/build-stc89-circuit.sh /tmp/stc89-circuit
```

To build just ACK EM BASIC and ACK Pascal, set `ACKDIR` and leave
the other compiler variables unset. This command builds the button
and L293D examples with both ACK languages.

```sh
ACKDIR=/path/to/ack/staging sh tools/build-stc89-circuit.sh /tmp/stc89-ack gpio-motor
```

Each selected build writes `named-button-led.ihx` and `l293d.ihx`. The
ACK Pascal images go directly in the output directory. ACK EM BASIC,
CrispBASIC, CrispLogo, and Cowgol use the `ack-basic`, `crispbasic`, `logo`, and `cowgol`
subdirectories. The [example directory](../examples/circuit/stc89) has
the source programs for each language.

| Consumer | Button and LED flash | L293D flash | Qualified compiler |
| --- | ---: | ---: | --- |
| ACK EM BASIC | 6,449 B | 6,326 B | [ACK `559681e`](https://github.com/CrispStrobe/ack/commit/559681efab2e6b0349c1aa2354eebab2e740bcd3) |
| CrispBASIC | 7,995 B | 8,153 B | CrispBASIC `ff47fbfb`, SDCC |
| CrispLogo | 5,240 B | 5,309 B | [CrispLogo `2a9b9cc`](https://github.com/CrispStrobe/CrispLogo/commit/2a9b9ccd0935401f4ec0e994d11b7b19f9901b03), SDCC 4.2.0 |
| Cowgol | 7,434 B | 7,942 B | Cowgol `c69bbcdf`, SDCC |
| ACK Pascal | 6,159 B | 6,082 B | [ACK `559681e`](https://github.com/CrispStrobe/ack/commit/559681efab2e6b0349c1aa2354eebab2e740bcd3) |

CrispLogo uses two bytes of auxiliary RAM per image. The SDCC link
report places its internal stack at `0x21`, with 223 bytes available.
Cowgol uses 163 bytes of auxiliary RAM for the button and LED, and 171
bytes for the motor. The SDCC link enforces 8 KiB flash and 256 bytes of
auxiliary RAM on top of the 256-byte internal RAM. [STC89C52RC specifications](https://www.stcmicro.com/STC/STC89C52RC.html)

Both ACK languages passed all 47 native routes on STC89C52RC,
including Stop and PCF8574 recovery. The records include the HEX
load map, code sizes, and the static XRAM and direct RAM bounds.
[Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/77d19fc561707d05c8aa5e8bf4fb86079c1279be/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-stc89c52rc)

## Wired simulation

For the button and LED, reuse the [pilot wiring](stc89-button-led.md#wiring).
A 2 ms press leaves the LED off. With the named API, five polls plus firmware
overhead settle within 29 ms on the five replay images. The LED draws
8.871 mA while held and returns to 0 mA after release.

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
for variant in . ack-basic crispbasic logo cowgol; do
  images="/tmp/stc89-circuit/$variant"
  node examples/circuit/stc89/replay.mjs "$board" "$emulator" \
    "$images/named-button-led.ihx" gpio || exit
  node examples/circuit/stc89/replay.mjs "$board" "$emulator" \
    "$images/l293d.ihx" motor || exit
done
```

The five consumer replays used the STC89 emulator image identified in the
[pilot receipt](stc89-button-led.md#simulator-result). The motor drive
intervals measured 258–264 ms forward, 269–275 ms reverse, and 125–129 ms
braking for requested intervals of 250, 260, and 120 ms. These timings
include the overhead of rearming Timer 0 and calling the named functions.

CrispLogo uses `logoc --target mcs51` with `LOGO_ENABLE_CIRCUIT=ON`.
Its [MCS-51 language profile](https://github.com/CrispStrobe/CrispLogo/blob/2a9b9cc/docs/COMPACT-C89.md#mcs-51-firmware)
uses integer values and procedure-local variables. The [button example](../examples/circuit/stc89/named-button-led.lgo)
and [L293D example](../examples/circuit/stc89/l293d.lgo) show how to call
the named APIs, handle return values, and leave the outputs idle.

The CrispWright command below runs the installed gallery schematic in
the headless Circuit simulator. For the button card it checks contact
bounce, the sustained press and LED current. For the motor card it
checks the motor phases and final coast. Both checks passed in all
five languages. [Build revisions and replay results](https://github.com/CrispStrobe/crispwright/blob/287b787266c9cc946630ac63c330c123f56c0538/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#standalone-gpio-display-and-sensor-rebuilds)

```sh
node scripts/verify-crisplib-stc89-standalone-gpio.mjs button-led /tmp/stc89-circuit/logo/named-button-led.ihx
node scripts/verify-crisplib-stc89-standalone-gpio.mjs l293d /tmp/stc89-circuit/logo/l293d.ihx
```
