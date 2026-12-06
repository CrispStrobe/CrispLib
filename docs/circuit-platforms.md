# Circuit execution and board adapters

A board target has three independent pieces: the compiler and runtime, the
logical or physical pin map, and GPIO, timing and bus operations. Each
qualification result names all three.

| Route | Firmware or runtime | Measured peripheral support |
| --- | --- | --- |
| Brickwright **Run in Circuit**, wired Uno | CrispBASIC browser interpreter, plus ACK EM BASIC, CrispLogo, Cowgol and ACK Pascal programs compiled to EM44 | The [Circuit qualification matrix](../PLAN.md#circuit-peripherals-for-the-five-language-consumers) covers all five consumers. Device, wire and clock behavior are simulated. |
| CrispBASIC named board target | Host WebAssembly with target-specific logical GPIO | Useful for checking pin names and scripts. Electrical circuits use Brickwright's Circuit host or a board simulator. [Named board targets](https://github.com/CrispStrobe/crispbasic/blob/main/BOARD-TARGETS.md) |
| Pico/RP2040 firmware | CrispBASIC emits native RP2040 code through Pico SDK. | The L293D example passed a wired CPU simulation. Standalone ACK Pascal for RP2040 remains open. The local Thumb toolchain rejected an immediate-form instruction in a console probe. |
| Z80 and CP/M | Native ACK Pascal .COM for a 7.3728 MHz Z80, with a 74HC374 latch on port 0x40 | The L293D example passed wired CPU simulation. Other I/O decoders and clock rates require separate ports. |
| Physical hardware | Target firmware and the board's electrical interface | Requires wiring, supply and logic-level checks and an independent trace or measured device response. |

## Reproduce the two native L293D routes

Build from a CrispLib checkout. For Pico, use CrispBASIC and the Pico SDK,
then connect GP9, GP4, and GP5 to EN1, IN1, and IN2. The program raises
GP13 after coasting at the end. [CrispBASIC board compilation](https://github.com/CrispStrobe/crispbasic/blob/main/COMPILING-BOARDS.md)

```sh
cat examples/circuit/l293d-pins.bas bindings/basic/gpio-motor.bas > /tmp/l293d.bas
crispbasic compile /tmp/l293d.bas --target pico --pico-sdk /path/to/pico-sdk -o /tmp/l293d.uf2
```

For the Z80, the decoder selects the latch on writes to low-byte port
0x40. Connect Q2, Q1, and Q0 to EN1, IN1, and IN2. The adapter owns the
entire latch and uses an interrupt-free busy wait tuned for 7.3728 MHz.
Its public ACK routines are `crisp_z80_motor(command)` and
`crisp_z80_wait(milliseconds)`. The motor command table is shared with the
[host library](l293d.md#wiring-and-arguments). For physical hardware,
arrange for the motor to stay disabled while the latch powers up and
until firmware initializes its value. A 74HC374 has no reset input.

```sh
ack -mcpm -.p -Iinclude -o /tmp/l293d.com examples/circuit/l293d-z80.p \
  c/ports/z80-latch/l293d.c c/ports/z80-latch/i80.s c/core/gpio.c
```

With Brickwright's normal dependencies installed, replay either firmware
against the circuit solver.

```sh
node scripts/verify-crisplib-motor-firmware.mjs pico /tmp/l293d.uf2
node scripts/verify-crisplib-motor-firmware.mjs z80-latch /tmp/l293d.com
```

Each replay cold-boots twice. It checks forward and reverse shaft velocity,
low enable during input changes, braking, coasting, and the three command
durations to within 1 ms. The two routes have simulator evidence. Physical
deployment requires matching wiring, logic levels and timing.

## Extend coverage

For a native port, reuse the command encoders and bus drivers with the board's
GPIO and timing primitives. The [I²C provider contract](../include/crisp/i2c_peripherals.h)
requires a repeated START between write and receive phases, an ACK on each
intermediate read byte, a NACK on the final byte, and a bounded timeout.
The [SPI contract](../include/crisp/spi_peripherals.h) uses mode 0, MSB first,
and one CS window per transfer. For UART, timer, memory-mapped or port-mapped
GPIO, qualify a named board and clock before making it available to callers.

To qualify a firmware route, build the exact user example for the target,
cold-boot the firmware in bw-board or Brickwright's CPU-backed circuit,
then measure the simulated pin and device outputs. For the L293D, check
enable low before direction changes, forward and reverse shaft motion,
and coast and brake. Record the board map and compiler revision. Use the
same circuit expectations with physical-board instrumentation to qualify
deployment.

[All Circuit services and return codes](circuit-peripherals.md) ·
[L293D examples and source](l293d.md)
