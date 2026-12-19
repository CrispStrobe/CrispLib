# GPIO, button debounce, LED PWM, and L293D on 65C02

All five examples compile to standalone 32 KiB ROMs for a 1 MHz W65C02.
The CrispWright command below runs the ROM against the solved Circuit
netlist and exercises the W65C22 registers, button, LED, L293D, and motor.
Physical-board testing is deferred.

## Named L293D motor control

Open **Circuit → Examples** in CrispWright and search for **CrispLib L293D
motor**. Choose **6502 Breadboard** and a language, then switch to **Sim mode**. The ROM
drives the motor forward, coasts, reverses, brakes, then coasts again.
The [L293D device reference](circuit-api/l293d.md) documents the functions
and links to all five programs.

The gallery board maps the VIA across `$6000–$7FFF`, covering both the
Eater `$6000` and G-Pascal `$7FF0` addresses. Connect PB2, PB1, and
PB0 to EN1, IN1, and IN2 as shown below. The board powers up with
the VIA pins as inputs and a 10 kΩ pull-down on EN1.

Build with the ACK, CrispBASIC, CrispLogo, Cowgol, and LLVM-MOS paths
listed in [Build and run the five ROMs](#build-and-run-the-five-roms).
The named examples compile all three C-generating consumers using
LLVM-MOS. Set `ACKDIR` to the staging directory when using an
uninstalled ACK.

```sh
tools/build-w65c22-l293d.sh /tmp/via-l293d
```

To link the named API into another VIA application, link the
[W65C22 provider](../c/ports/w65c22/circuit.c),
[L293D driver](../c/core/l293d_circuit.c), and
[GPIO implementation](../c/core/gpio.c). Enable
`CRISP_W65C22_L293D` on the provider and set
`CRISP_L293D_PIN_FIRST=8` and `CRISP_L293D_PIN_LAST=15` on the
driver. Call `crisp_w65c22_circuit_init()` before Begin.

In the CrispWright checkout, replay the ROM against the gallery
schematic. Use `gpascal` for ACK EM BASIC or ACK Pascal's console,
and `eater` for the other three. Each replay checks two cold boots,
every Timer 1 tick, safe direction changes, and Coast after a simulated
timer fault.

```sh
node scripts/verify-crisplib-via-l293d.mjs gpascal /tmp/via-l293d/pascal.rom
node scripts/verify-crisplib-via-l293d.mjs eater /tmp/via-l293d/cowgol.rom
```

## Combined GPIO, LED and motor bench

| Consumer | VIA | Console | Complete firmware example |
| --- | --- | --- | --- |
| ACK EM BASIC | $7FF0 | G-Pascal PA1, 4800 baud | [ACK BASIC](../examples/circuit/gpio-motor-via-ack.bas) |
| CrispBASIC | $6000 | Eater W65C51 at $5000, 19200 baud | [CrispBASIC](../examples/circuit/gpio-motor-via.bas) |
| CrispLogo | $6000 | Eater W65C51 at $5000, 19200 baud | [CrispLogo](../examples/circuit/gpio-motor-via.lgo) |
| Cowgol | $6000 | Eater W65C51 at $5000, 19200 baud | [Cowgol](../examples/circuit/gpio-motor-via.cow) |
| ACK Pascal | $7FF0 | G-Pascal PA1, 4800 baud | [ACK Pascal](../examples/circuit/gpio-motor-via.p) |

## Wiring

The provider reserves all of port B and Timer 1. The console can use port A.
Use a 5 V logic supply and a common ground with the motor supply. For a
physical L293D, connect VCC1 to the logic supply and VCC2 to the motor
supply. The simulator models a single driver supply. Tie the unused
channel's enable and direction inputs low. Motor direction names assume
the leads are wired as in the fixture.
[W65C22 datasheet](https://www.westerndesigncenter.com/wdc/documentation/w65c22.pdf) ·
[L293D datasheet](https://www.ti.com/lit/ds/symlink/l293d.pdf)

| Circuit pin | CrispLib pin | Wiring |
| --- | --- | --- |
| PB0 | 8 | L293D IN2 |
| PB1 | 9 | L293D IN1 |
| PB2 | 10 | L293D EN1, with 10 kΩ to ground to keep the channel idle at power-up |
| PB3 | 11 | 1 kΩ resistor in series with a green LED to ground |
| PB4 | 12 | Optional test marker. The replay closes or opens the physical switch model after a marker edge. |
| PB5 | 13 | Momentary switch to ground and a 10 kΩ pull-up to 5 V |
| PB6, PB7 | 14, 15 | Spare GPIO |

## API and implementation

The [C provider](../c/ports/w65c22/circuit.c) takes the same service
numbers as the [Circuit ABI](../include/crisp/circuit.h). Its
[initialization function](../include/crisp/w65c22_circuit.h)
`crisp_w65c22_circuit_init()` starts with all port B pins as inputs
and the output latch low. Compile with `-DCRISP_VIA_BASE=0x7ff0` for
the ACK address or use the default `$6000` decode.
[Cowgol's provider](../bindings/cowgol/eater6502/via-circuit.coh)
uses the same services with `ClViaCircuitInit()` and `ClViaCircuit()`.

| Service | Arguments after service number | Behavior |
| --- | --- | --- |
| 1 · Mode | `pin, mode, 0, 0` | Mode 0 is input. Mode 1 starts the output low. Use an external pull-up or pull-down for an input that needs a defined idle level. Mode 2 returns −1. |
| 2 · Write | `pin, level, 0, 0` | Drives a configured output low (0) or high (1). |
| 3 · Read | `pin, 0, 0, 0` | Returns 0 or 1. Input mode samples the pin, and output mode reads the VIA latch. |
| 4 · Wait | `milliseconds, 0, 0, 0` | Waits 0–32767 ms synchronously. An unobserved Timer 1 flag returns −2. |
| 5 · Debounce | `state, rawLevel, samples, 0` | Returns a new packed state. Bit 0 is the stable level, with the candidate count above it. Initialize state to the first raw reading, then feed each returned state into the next sample. The threshold is 1–255. Active-low buttons are pressed when the stable bit is 0. |
| 6 · PWM | `pin, dutyPercent, periodMs, cycles` | Drives a configured output for the requested frames. The high phase is rounded to the nearest millisecond. Duty is 0–100 and period × cycles is at most 32767 ms. The output ends low on completion or timer error. |
| 7 · Motor | `enable, input1, input2, command` | Uses three distinct outputs. Commands 0–3 are coast, forward, reverse, brake. The provider lowers enable before changing the two direction pins. |

Success returns 0 unless the service returns a reading or packed
state. Unsupported services or invalid arguments return −1. After
starting the motor, handle a wait error by calling service 7 with
command 0. The examples take that recovery path. Timer 1 is polled
at 1 MHz with its IRQ masked. GPIO operations and language calls
around the wait add time to externally observed pulses.

### Forward for 200 ms, then coast

Every snippet assumes the provider is initialized and pins 10, 9,
and 8 have been set to output mode with service 1. The complete examples
also check status and exercise brake, reverse, and fault recovery.

**ACK EM BASIC** uses the [reference-argument adapter](../c/ports/w65c22/ack-basic.c).
Call `clbviainit(R%)` once first.

```basic
100 OP%=7:A%=10:B%=9:C%=8:D%=1:CALL clbcircuit(OP%,A%,B%,C%,D%,R%)
110 OP%=4:A%=200:B%=0:C%=0:D%=0:CALL clbcircuit(OP%,A%,B%,C%,D%,R%)
120 OP%=7:A%=10:B%=9:C%=8:D%=0:CALL clbcircuit(OP%,A%,B%,C%,D%,R%)
```

**CrispBASIC** uses `FNclcircuit` with the compact native compiler.
The [startup wrapper](../examples/circuit/via-main.c) initializes the provider.

```basic
100 r%=FNclcircuit(7,10,9,8,1)
110 r%=FNclcircuit(4,200,0,0,0)
120 r%=FNclcircuit(7,10,9,8,0)
```

**CrispLogo** uses the compact C89 Circuit reporter and the same startup wrapper.

```logo
make "result (clcircuit 7 10 9 8 1)
make "result (clcircuit 4 200 0 0 0)
make "result (clcircuit 7 10 9 8 0)
```

**Cowgol** includes `via-circuit.coh` and calls `ClViaCircuitInit()` first.

```text
var result := ClViaCircuit(7, 10, 9, 8, 1);
result := ClViaCircuit(4, 200, 0, 0, 0);
result := ClViaCircuit(7, 10, 9, 8, 0);
```

**ACK Pascal** declares the external C functions and calls
`crisp_w65c22_circuit_init` first.

```pascal
result := clcircuit(7, 10, 9, 8, 1);
result := clcircuit(4, 200, 0, 0, 0);
result := clcircuit(7, 10, 9, 8, 0);
```

## Build and run the five ROMs

Use ACK with the `eater65c02` target (verified at `41041488`),
CrispBASIC `8a29a23`, CrispLogo `dec2508` with `LOGO_ENABLE_CIRCUIT=ON`,
Cowgol `c69bbcdf`, cc65 2.18, and LLVM-MOS SDK 23.4.0.
[ACK build instructions](https://github.com/CrispStrobe/ack/blob/main/README) ·
[CrispLogo compiler profile](https://github.com/CrispStrobe/CrispLogo/blob/main/docs/COMPACT-C89.md) ·
[Cowgol Eater build](https://github.com/CrispStrobe/cowgol/blob/master/doc/brickwright-retro.md) ·
[LLVM-MOS SDK 23.4.0](https://github.com/llvm-mos/llvm-mos-sdk/releases/tag/v23.4.0)

The ACK BASIC ROM links a [small integer console runtime](../examples/circuit/via-ack-basic-console.c)
for this board. It covers the console operations used in the example.
Floating point, file I/O, and BASIC signal handling require additional
runtime support on this target. LLVM-MOS links the generated Logo C89
and uses the [Eater serial console hooks](../examples/circuit/via-llvm-mos-console.c).
Set the following tool and checkout paths before running the build script.

```sh
export ACK=/path/to/ack/bin/ack
export CRISPBASIC_SOURCE=/path/to/crispbasic
export CRISPBASIC=$CRISPBASIC_SOURCE/bin/crispbasic.mjs
export LOGOC=/path/to/logoc
export COWGOL_SOURCE=/path/to/cowgol
export MOS_EATER_CLANG=/path/to/llvm-mos/bin/mos-eater-clang
tools/build-w65c22-examples.sh /tmp/crisplib-via-roms
```

Run the replay from CrispWright with its pinned bw-board and
bw-circuit-ui dependencies installed. The fixture toggles the switch
with bouncing edges, measures LED current and pulse time, checks both
shaft directions and brake, observes every Timer 1 tick, and repeats
from a cold boot. Two fault runs suppress the flag during PWM and
during forward drive and check that the outputs return low.
[Wired fixture](https://github.com/CrispStrobe/crispwright/blob/main/overlay/scratch-gui/static/code-examples/crisplib-via-gpio-motor-bench.json) ·
[Verification results](https://github.com/CrispStrobe/crispwright/blob/main/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#native-65c02-w65c22-gpio-and-motor)

```sh
for rom in crispbasic logo cowgol; do
  node scripts/verify-crisplib-via-firmware.mjs eater "/tmp/crisplib-via-roms/$rom.rom"
done
for rom in ack-basic pascal; do
  node scripts/verify-crisplib-via-firmware.mjs gpascal "/tmp/crisplib-via-roms/$rom.rom"
done
```
