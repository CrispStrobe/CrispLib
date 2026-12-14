# L293D motor control on Raspberry Pi Pico

In Brickwright, open **Circuit → Examples** and search for **CrispLib
L293D**. Choose **Pico** or **Pico 2** and one of the five languages,
then start the simulation.
The program coasts for 40 ms, drives forward for 250 ms, coasts for
160 ms, reverses for 260 ms, brakes for 120 ms, and coasts again. The
Controller serial output reports `MOTOR OK` (CrispLogo prints `MOTOR-OK`).

## Wiring

Connect GP9 to the L293D channel enable (pin 1), with a 10 kΩ pull-down
to ground. Connect GP4 to input 1 (pin 2) and GP5 to input 2 (pin 7).
Connect the motor to channel outputs 1Y and 2Y (pins 3 and 6). Use a
common ground for the Pico, bridge, and motor supply. Drive the L293D
logic supply from 5 V and choose the motor supply to suit the motor
and driver's limits. Tie unused channel enable low. GP0 and GP1 carry
the UART0 console. [Pico GPIO wiring](pico-gpio-motor.md#wiring) ·
[TI L293D datasheet](https://www.ti.com/lit/ds/symlink/l293d.pdf)

## API

The [L293D device reference](circuit-api/l293d.md) defines Begin, Forward,
Reverse, Coast, and Brake. Its five language panels use this same
interface. The complete programs below show this board's startup,
GPIO selection, and timing.

## Language examples

| Language | Complete firmware source |
| --- | --- |
| ACK EM BASIC | [l293d-ack.bas](../examples/circuit/pico-i2c/l293d-ack.bas) |
| CrispBASIC | [l293d.bas](../examples/circuit/pico-i2c/l293d.bas) |
| CrispLogo | [l293d.lgo](../examples/circuit/pico-i2c/l293d.lgo) |
| Cowgol | [l293d.cow](../examples/circuit/pico-i2c/l293d.cow) |
| ACK Pascal | [l293d.p](../examples/circuit/pico-i2c/l293d.p) |

## Build and verify

Set `CRISPBASIC`, `LOGOC`, `COWGOL_SOURCE`, `PICO_SDK_PATH`, and `ACK`
as in the [Pico build guide](pico-i2c.md#build-with-pico-sdk). Use the
Circuit-enabled compact compiler variants. Make the Arm toolchain, Ninja,
CMake, and picotool available.

```sh
tools/build-pico-circuit.sh l293d /tmp/pico-l293d pico
tools/build-pico-circuit.sh l293d /tmp/pico2-l293d pico2
```

Run either replay from Brickwright.

```sh
node scripts/verify-crisplib-l293d-firmware.mjs /tmp/pico-l293d/cowgol.uf2 pico
node scripts/verify-crisplib-l293d-firmware.mjs /tmp/pico2-l293d/cowgol.elf pico2
```
The replay checks repeatable cold boots, the drive times, direction
changes with enable low, and enable release when the CPU is reset while
driving. The examples are qualified in the wired RP2040 and RP2350 simulators.
