# Circuit execution and board adapters

A board target has three independent pieces: the compiler and runtime, the
logical or physical pin map, and GPIO, timing and bus operations. Each
qualification result names all three.

| Route | Firmware or runtime | Measured peripheral support |
| --- | --- | --- |
| Brickwright **Run in Circuit**, wired Uno | CrispBASIC browser interpreter, plus ACK EM BASIC, CrispLogo, Cowgol and ACK Pascal programs compiled to EM44 | The [Circuit qualification matrix](../PLAN.md#circuit-peripherals-for-the-five-language-consumers) covers all five consumers. Device, wire and clock behavior are simulated. |
| CrispBASIC named board target | Host WebAssembly with target-specific logical GPIO | Useful for checking pin names and scripts. Electrical circuits use Brickwright's Circuit host or a board simulator. [Named board targets](https://github.com/CrispStrobe/crispbasic/blob/main/BOARD-TARGETS.md) |
| Pico/RP2040 firmware | CrispBASIC and ACK Pascal as flash UF2, and Cowgol as a native SRAM image. | All three compiled L293D examples passed wired CPU simulation at 3.3 V GPIO logic. |
| Arduino Uno firmware | CrispBASIC and Cowgol, linked with AVR GCC for ATmega328P | Both compiled L293D examples passed wired CPU simulation at 5 V GPIO logic. |
| Z80 and CP/M | Native ACK Pascal .COM for a 7.3728 MHz Z80, with a 74HC374 latch on port 0x40 | The compiled L293D example passed wired CPU simulation. Other I/O decoders and clock rates require separate ports. |
| Eater 65C02 firmware | Cowgol 32 KiB ROM, 1 MHz CPU, W65C22 at $6000 | The compiled L293D example passed wired CPU simulation at 5 V GPIO logic. A stalled Timer 1 caused firmware to release the motor and report an error. |
| Physical hardware | Target firmware and the board's electrical interface | The native examples below have simulator coverage. Physical-board qualification is deferred. |

## Build and replay native L293D firmware

Run the build commands from a CrispLib checkout. For both Pico examples,
connect GP9, GP4, and GP5 to EN1, IN1, and IN2. The program raises GP13
after coasting at the end. Use the same wiring with D9, D4, D5 and D13
on the Uno. The replay powers the L293D separately at 5 V and shares
ground with the controller. [TI L293D datasheet](https://www.ti.com/lit/ds/symlink/l293d.pdf)

### CrispBASIC on Pico and Uno

Build the same program for either board. Use a CrispBASIC revision with
the AVR flash diagnostics fix for the Uno build. [CrispBASIC board compilation](https://github.com/CrispStrobe/crispbasic/blob/main/COMPILING-BOARDS.md) · [AVR compiler fix](https://github.com/CrispStrobe/crispbasic/commit/013295f)

```sh
cat examples/circuit/l293d-pins.bas bindings/basic/gpio-motor.bas > /tmp/l293d.bas
crispbasic compile /tmp/l293d.bas --target pico --pico-sdk /path/to/pico-sdk -o /tmp/l293d-basic.uf2
crispbasic compile /tmp/l293d.bas --target arduino-uno --cc /path/to/avr-gcc -o /tmp/l293d-uno.hex
```

### ACK Pascal on Pico

Build ACK at revision `636de9afac3689172ef79fd16a5e4926894201e6`.
After installing the host build dependencies, run the following in that
ACK checkout. Use its staged `bin/ack` for the firmware command below.
[ACK RP2040 Pascal integration branch](https://github.com/CrispStrobe/ack/tree/work/crisplib-rp2040-pascal)

```sh
mkdir -p .obj/native/tmp
sed 's/^PLATS = all$/PLATS = em44 cpm rp2040/' Makefile > .obj/native/Makefile
TMPDIR="$PWD/.obj/native/tmp" gmake -f .obj/native/Makefile OBJ=.obj/native \
  PREFIX="$PWD/.obj/native/staging" LUA=lua AB_SANDBOX=no +compiler
TMPDIR="$PWD/.obj/native/tmp" gmake -f .obj/native/Makefile OBJ=.obj/native \
  PREFIX="$PWD/.obj/native/staging" LUA=lua AB_SANDBOX=no plat/rp2040/+all
export PATH="$PWD/.obj/native/staging/bin:$PATH"
```

Return to CrispLib to build the example. It links the C89 adapter directly
and uses the Pico's 12 MHz crystal for timer delays. The RP2040 Pascal
runtime omits `encaps`. [RP2040 datasheet](https://datasheets.raspberrypi.com/rp2040/rp2040-datasheet.pdf)

```sh
ack -mrp2040 -.p -Iinclude -o /tmp/l293d-pascal.uf2 examples/circuit/l293d-pico.p \
  c/ports/rp2040/l293d.c c/core/gpio.c
```

| Adapter routine | Contract |
| --- | --- |
| `crisp_pico_init()` | Configure GP9, GP4, GP5 and GP13 as outputs with the motor released. Initialize the timer. Call once before using the three routines below. Returns 0 or -1 on startup timeout. |
| `crisp_pico_motor(command)` | Write coast, forward, reverse or brake using commands 0 through 3. Returns 0 or -1 for an invalid command. Invalid commands leave the pins unchanged. |
| `crisp_pico_wait(milliseconds)` | Busy-wait for an interval from 1 to 32767 ms. Values outside that range return immediately. |
| `crisp_pico_done()` | Raise GP13 so the simulator can observe program completion. |

[Pascal example](../examples/circuit/l293d-pico.p) · [RP2040 C adapter](../c/ports/rp2040/l293d.c)

### ACK Pascal on Z80/CP/M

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

### Cowgol on Pico, Uno and Eater 65C02

The same source uses GP9, GP4, and GP5 on Pico or D9, D4, and D5 on Uno
for EN1, IN1, and IN2. The Eater example uses W65C22 PB2, PB1, and PB0, which Cowgol addresses as pins
10, 9, and 8. The Eater fixture uses the 1 MHz breadboard computer map
with RAM at $0000–$3FFF, ROM at $8000–$FFFF, W65C22 at $6000, and
W65C51 at $5000. [W65C22 datasheet](https://www.westerndesigncenter.com/wdc/documentation/w65c22.pdf)

Run the following from the Cowgol checkout at revision
`c69bbcdffc776fb4924b1376be0db63954630ae0`. Set `CRISPLIB` to an
absolute path. On macOS, pass `--bootstrap-cc clang` to the Pico and Uno drivers.
[Build dependencies and Eater runtime](https://github.com/CrispStrobe/cowgol/blob/master/doc/brickwright.md#native-eater-65c02-rom) · [Pico SRAM loader and runtime](https://github.com/CrispStrobe/cowgol/blob/master/doc/brickwright-rp2040.md)

```sh
CRISPLIB=/path/to/CrispLib
python3 scripts/compile-rp2040.py --emit bin \
  -I "$CRISPLIB/bindings/cowgol/board" \
  -o /tmp/l293d-cowgol-pico.bin "$CRISPLIB/examples/circuit/l293d-pins.cow"
python3 scripts/compile.py --profile arduino-uno --cc avr-gcc \
  -I "$CRISPLIB/bindings/cowgol/board" \
  -o /tmp/l293d-cowgol-uno.elf "$CRISPLIB/examples/circuit/l293d-pins.cow"
avr-objcopy -j .text -j .data -O ihex /tmp/l293d-cowgol-uno.elf /tmp/l293d-cowgol-uno.hex
python3 scripts/compile-eater6502.py --assembler-provider ca65 \
  -I "$CRISPLIB/bindings/cowgol/board" -I "$CRISPLIB/bindings/cowgol/eater6502" \
  -o /tmp/l293d-cowgol-eater.bin "$CRISPLIB/examples/circuit/l293d-eater6502.cow"
```

The Pico binary loads at `0x20000000` and starts through its SRAM reset
vector. The Eater ROM loads at `$8000` and boots through the 65C02 reset
vector. All three examples print `MOTOR OK` on the board console. The shared Pico
and Uno source also raises pin 13 after coasting. The Pico
replay also checks the runtime's completion mailbox and halted state.

| Cowgol routine | Contract |
| --- | --- |
| `ClGpioMotorInit(enable, a, b)` | Set three distinct digital pins to low outputs. Call once before running a channel. Returns 0 or -1 for duplicate pin IDs. |
| `ClGpioMotor(enable, a, b, command)` | Apply command 0 for coast, 1 for forward, 2 for reverse, or 3 for brake. Drops enable before changing direction inputs. Returns 0 or -1 for a bad command or duplicate pins. A return of -1 leaves the pins unchanged. |
| `ClViaTimerInit()` | Select W65C22 Timer 1 free-run mode for waits on the 1 MHz board. Call once on Eater before waiting. The binding owns Timer 1, masks its IRQ, and leaves PB7 under GPIO control. |
| `ClViaWait(milliseconds)` | Wait for 0–65,535 Timer 1 ticks. Zero returns immediately. Returns 0 when complete or -1 if a tick fails to arrive within the poll budget. The Eater example releases the motor on failure. |

Use pin IDs accepted by the selected Cowgol runtime. Its GPIO routines
report invalid IDs directly and stop the program. Reserve the motor pins
for this channel. On Eater the Cowgol runtime keeps a VIA output latch
shadow, so application GPIO writes should use the same runtime routines.
The Eater delay requires exclusive access to T1 and uninterrupted polling.
[Motor binding](../bindings/cowgol/board/gpio-motor.coh) ·
[Eater timer](../bindings/cowgol/eater6502/via-timer.coh) ·
[Eater example](../examples/circuit/l293d-eater6502.cow) ·
[Pico and Uno example](../examples/circuit/l293d-pins.cow)

### Replay in Brickwright

Run these commands from a Brickwright checkout with its dependencies installed.

```sh
node scripts/verify-crisplib-motor-firmware.mjs pico /tmp/l293d-basic.uf2
node scripts/verify-crisplib-motor-firmware.mjs pico /tmp/l293d-pascal.uf2
node scripts/verify-crisplib-motor-firmware.mjs arduino-uno /tmp/l293d-uno.hex
node scripts/verify-crisplib-motor-firmware.mjs z80-latch /tmp/l293d.com
node scripts/verify-crisplib-motor-firmware.mjs pico-sram /tmp/l293d-cowgol-pico.bin
node scripts/verify-crisplib-motor-firmware.mjs arduino-uno /tmp/l293d-cowgol-uno.hex
node scripts/verify-crisplib-motor-firmware.mjs eater6502 /tmp/l293d-cowgol-eater.bin
```

Each replay cold-boots twice and checks shaft velocity in both directions,
enable low during direction changes, braking, coasting, and GPIO voltage.
The three command intervals have a 1 ms tolerance for Pico and Z80, 2 ms
for Eater, and 6 ms for Uno. The 8-bit windows include compiled procedure
overhead. The Eater replay also holds the timer flag low and checks that
firmware releases the motor and prints `MOTOR ERROR`.
[Brickwright firmware acceptance results](https://github.com/CrispStrobe/brickwright/blob/main/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#native-l293d-firmware)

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
