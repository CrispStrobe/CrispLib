# L293D motor control on Raspberry Pi Pico

In Brickwright, open **Circuit → Examples** and search for **Pico L293D
motor control**. Open the card for your language and switch to **Sim**.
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

## API in all five languages

Begin sets enable low, configures the direction pins, and returns a
nonnegative motor handle or a negative error. Keep that handle for
Forward, Reverse, Coast, and Brake. Directions use full drive. Coast
disables the outputs. Brake drives both outputs low while enabled.
Each motor command returns zero or a negative status. The provider
releases enable before changing the direction inputs. [API and C source](stm32-l293d.md#api)

| Language | Initialize with GP9, GP4, GP5 | Commands | Complete source |
| --- | --- | --- | --- |
| ACK EM BASIC | `CALL clbrpinit(STATUS%)`, then `CALL clbl293dbegin(EN%,IN1%,IN2%,MOTOR%)` | `CALL clbl293dforward(MOTOR%,STATUS%)`, `clbl293dreverse`, `clbl293dcoast`, `clbl293dbrake` | [l293d-ack.bas](../examples/circuit/pico-i2c/l293d-ack.bas) |
| CrispBASIC | Set `enable%=9: inputA%=4: inputB%=5`, then `GOSUB 1000` | `GOSUB 1100` forward, `1200` reverse, `1300` coast, `1400` brake | [l293d.bas](../examples/circuit/pico-i2c/l293d.bas) |
| CrispLogo | `make "motor (l293d.begin 9 4 5)` | `(l293d.forward :motor)`, `(l293d.reverse :motor)`, `(l293d.coast :motor)`, `(l293d.brake :motor)` | [l293d.lgo](../examples/circuit/pico-i2c/l293d.lgo) |
| Cowgol | `var motor := L293DBegin(9, 4, 5);` | `L293DForward(motor)`, `L293DReverse(motor)`, `L293DCoast(motor)`, `L293DBrake(motor)` | [l293d.cow](../examples/circuit/pico-i2c/l293d.cow) |
| ACK Pascal | Check `crisp_rp2040_circuit_init`, then `motor := crisp_l293d_begin(9, 4, 5)` | `crisp_l293d_forward(motor)`, `crisp_l293d_reverse(motor)`, `crisp_l293d_coast(motor)`, `crisp_l293d_brake(motor)` | [l293d.p](../examples/circuit/pico-i2c/l293d.p) |

The Pico SDK initializes the provider for CrispBASIC, CrispLogo, and
Cowgol. The [RP2040 Circuit provider](../c/ports/rp2040/i2c_circuit.c)
adds services 41 and 42 when built with `CRISP_RP2040_L293D` and linked
with [l293d_circuit.c](../c/core/l293d_circuit.c). Service 41 rejects GPIO
reserved by the board or an active bus. The same bus exclusions apply
when a command is issued on a previously configured channel.

## Build and verify

Set `CRISPBASIC`, `LOGOC`, `COWGOL_SOURCE`, `PICO_SDK_PATH`, and `ACK`
as in the [Pico build guide](pico-i2c.md#build-with-pico-sdk). Use the
Circuit-enabled compact compiler variants. Make the Arm toolchain, Ninja,
CMake, and picotool available.

```sh
tools/build-pico-l293d.sh /tmp/pico-l293d
```

From Brickwright, replay an image with
`node scripts/verify-crisplib-l293d-firmware.mjs /tmp/pico-l293d/cowgol.uf2 pico`.
The replay checks repeatable cold boots, the drive times, direction
changes with enable low, and enable release when the CPU is reset while
driving. The examples are qualified in the wired RP2040 simulator.
Physical hardware qualification is pending.
