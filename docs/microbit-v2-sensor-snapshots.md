# I²C sensors on micro:bit V2

The micro:bit V2 breakout uses P0 for SCL and P1 for SDA. In CrispLib
those pin arguments are 0 and 1. Connect the five sensors and two
4.7 kΩ pull-ups to the 3.3 V rail and share ground. The provider uses
the nRF52833's 64 MHz core and a 1 MHz TIMER1 timebase. The example
reports on the USB-interface UART at 115200 baud. [Board pins and UART mapping](https://docs.labwired.com/boards/microbit-v2/) ·
[Nordic TIMER reference](https://docs.nordicsemi.com/r/bundle/ps_nrf52833/page/timer.html?contentId=xjIUXoUpcxJ9KsOADNL4mQ)

| Device API | Address | What the example checks |
| --- | --- | --- |
| [TCS34725 color sensor](circuit-api/tcs34725.md) | `0x29` | 50,000 clear counts in the RGBC burst |
| [INA219 shunt and bus monitor](circuit-api/ina219.md) | `0x40` | Signed shunt code −1250 and bus voltage register `0x2582` |
| [MPU6050 motion sensor](circuit-api/mpu6050.md) | `0x68` | Y acceleration −0.5 g and X gyro −20 °/s |
| [VEML7700 ambient light sensor](circuit-api/veml7700.md) | `0x10` | 40,000 ambient counts and 25,600 white counts |
| [SGP30 raw gas signals](circuit-api/sgp30.md) | `0x58` | Raw hydrogen code 38 and ethanol code 26 after both CRC checks |

Call the device's `Begin` once if it has one. Then call `Sample`, check
the return status, and use the named getters before sampling another
device. The SGP30 raw acquisition starts with `Sample`. Each device
reference shows the signatures, byte order, return values, and
examples in all five languages.

## Source and build

The micro:bit build uses the same named test programs as the AVR fixture.
It substitutes the breakout pins and selects the micro:bit UART fixture
for ACK EM BASIC. Find the board-specific programs in `snapshot-source/`
inside the build directory.

- [ACK EM BASIC](../examples/circuit/atmega328p/sensor-snapshots-ack.bas)
- [CrispBASIC](../examples/circuit/atmega328p/sensor-snapshots.bas)
- [CrispLogo](../examples/circuit/atmega328p/sensor-snapshots.lgo)
- [Cowgol](../examples/circuit/atmega328p/sensor-snapshots.cow)
- [ACK Pascal](../examples/circuit/atmega328p/sensor-snapshots.p)

Set the compiler paths from the [micro:bit V2 tool setup](microbit-v2-circuit.md#build-and-replay), then build the native HEX images.

```sh
tools/build-microbit-v2-circuit.sh /tmp/microbit-sensors sensor-snapshots
```

## Simulator qualification

The electrical replay passed two cold boots and four sensor faults in
each of the five languages. It verified all five wire responses, the
empty sample cache after a NACK, the color and light integration waits,
both SGP30 CRC checks, and high-impedance idle lines. The SGP30 wait was
25.015 ms and VEML7700 clock periods were 13.5–14.5 µs.

The replay and gallery use the published LabWired TIMER clock correction
and the bw-board GPIO bridge that samples direction and output together.
All 30 electrical cases and five Chromium gallery runs passed against
the published WebAssembly. The provider checks passed and Brickwright main
pins both providers. A wired CLI replay with bw-board `8318abe9` and
LabWired `2edfa4d6` passed the same 30 cases across the five languages.
It checked two cold boots per language, a wrong device ID, a sensor
that stayed unready, and each SGP30 checksum fault independently.
[Current engine assets](https://github.com/CrispStrobe/bw-board/releases/tag/labwired-wasm-2edfa4d6)
[Brickwright gallery source](https://github.com/CrispStrobe/brickwright/commit/6598eb9db643d6d12d286069b63a545b76bd43fe) ·
[Combined hosted build](https://github.com/CrispStrobe/brickwright/actions/runs/49027466263)
[LabWired TIMER source](https://github.com/CrispStrobe/labwired-core/commit/8a0518796446d5953e83a28c3a10738c6eacb11b) ·
[bw-board GPIO release candidate](https://github.com/CrispStrobe/bw-board/commit/bc3681964458d9653661708383f084ba69412a71)

In a Brickwright checkout with those simulator revisions and prepared
GUI assets, replay the firmware with this command.

```sh
for language in ack-basic crispbasic logo cowgol pascal; do
  node scripts/verify-crisplib-sensor-snapshots.mjs microbit-v2 \
    "/tmp/microbit-sensors/$language/sensor-snapshots.hex"
done
```

In a build that includes the gallery cards, search for **CrispLib
micro:bit V2 I²C sensor snapshots** under **Circuit → Examples**.
Switch to **Sim**, reveal the right pane if it is hidden, and select
**Controller**. The serial console shows `SENSOR OK` when the readings
match the example circuit. All five cards passed in local Chromium with
LabWired `2edfa4d6`, using the qualified Brickwright `94f2dc3c` GUI bundle,
bw-board `8318abe9`, and bw-circuit-ui `cc1ff08`. The replay checked the
serial message, both released I²C lines, and the complete SGP30 read.
[Original LabWired release](https://github.com/CrispStrobe/bw-board/releases/tag/labwired-wasm-8a051879) ·
[bw-board release evidence](https://github.com/CrispStrobe/bw-board/actions/runs/49015803146)
