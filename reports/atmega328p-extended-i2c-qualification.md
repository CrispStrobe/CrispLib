# Native I²C examples on Uno R3 and classic Nano

Build and run DS1307, MCP23017, DS1621, ADXL345 and SHT3x programs as native
ATmega328P firmware. Each device has a named API and example in ACK EM BASIC,
CrispBASIC, CrispLogo, Cowgol and ACK Pascal.

| Device | API | What the firmware checks |
| --- | --- | --- |
| DS1307 | [Clock and calendar](../docs/circuit-api/ds1307.md) | February 28 rolls over to February 29, 2024. An invalid date is rejected. |
| MCP23017 | [GPIO expander](../docs/circuit-api/mcp23017.md) | GPIOA reads back a driven output and an input held high by the expander’s pull-up. |
| DS1621 | [Thermometer](../docs/circuit-api/ds1621.md) | Start conversion, wait for the ready bit, read −10.5 °C and stop conversion. |
| ADXL345 | [Accelerometer](../docs/circuit-api/adxl345.md) | Configure full-resolution measurement and read positive and negative signed axes. |
| SHT3x | [Temperature and humidity](../docs/circuit-api/sht3x.md) | Read a signed temperature and relative humidity after a single-shot conversion. An unused address returns NACK. |

[Program sources](../examples/circuit/atmega328p) · [ATmega328P I²C provider](../c/ports/atmega328p/i2c-device-circuit.c)

## Build and replay

Use the [ATmega328P toolchain setup](../docs/atmega328p-sensor-snapshots.md).
On both boards the provider drives SCL on A5 and SDA on A4, with open-drain
signalling and Timer1 timing. The replay uses the original device bench and
seats the chosen ATmega328P board with its existing wiring.

Run from the CrispLib checkout. Set `CRISPWRIGHT_ROOT` to a checkout of the
[CrispWright gallery revision](https://github.com/CrispStrobe/crispwright/commit/e870986fb6bc053931ea4373ca4d08a658b29ffa)
with dependencies installed. This revision includes the replay helper, the
bench fixtures and the qualified simulator pin.

```sh
out=$(mktemp -d)
device=mcp23017
tools/build-atmega328p-circuit.sh "$out" "$device"
tools/build-atmega328p-ack-circuit.sh "$device" "$out"

for board in uno nano; do
    for language in crispbasic logo cowgol ack-basic ack-pascal; do
        node tools/replay-atmega328p-i2c-devices.mjs \
            "$CRISPWRIGHT_ROOT" "$board" "$device" "$out/$language.hex" || exit 1
    done
done
```

Set `device` to `ds1307`, `ds1621`, `adxl345` or `sht3x` to run a different fixture.

## Simulator results

All 25 firmware images compiled. All 50 device, language and board
combinations passed. Each combination ran two cold boots and two separate
fault injections, for 100 cold boots and 100 held-line checks. The replay
checked the program result and the I²C trace, including returned register
data, repeated starts, bus release and faults with SDA or SCL held low.
The SHT3x replay also checked the conversion wait and address NACK.

| Dependency | Qualification revision |
| --- | --- |
| CrispWright fixtures | [596cc0aa28160950f630a107a33146916b7908fc](https://github.com/CrispStrobe/crispwright/commit/596cc0aa28160950f630a107a33146916b7908fc) |
| Circuit UI parts | [c6051ef1836a9e07009799b6cf83fb2b4c8c1ab8](https://github.com/CrispStrobe/cw-circuit-ui/commit/c6051ef1836a9e07009799b6cf83fb2b4c8c1ab8) |
| Board simulator | [37e9005985920850f884e772a3d706dd563c57b7](https://github.com/CrispStrobe/cw-board/pull/945/commits/37e9005985920850f884e772a3d706dd563c57b7) |
| AVR GCC | 7.3.0 |
| CrispLogo compiler | a99d45209d19061ae7804a2566294b3a3226340c |
| CrispBASIC compiler script SHA-256 | `f4f0d29c0964afc6e51e498d33ed8173d1d984763338fc8957302fd3ad7034f3` |

The GCC-linked images used 6,800–16,946 bytes of flash and 169–1,397 bytes
of static SRAM. The ACK images used 24,400–27,420 bytes of flash and
182–206 bytes of static SRAM, including alignment.

## Circuit and Code galleries

The gallery revision passed a second 50-combination replay using the
[ENG release simulator pin](https://github.com/CrispStrobe/cw-board/commit/d3bad0e435b3cd442ee2a72fb77357371d478851).
The Circuit and Code catalogs resolved every Uno and Nano choice to its
qualified bench and firmware. The five editable Pico choices per device
remained available. This pin also passed 79 focused tests for the board fast
path, GPIO and classic CPU features.

```sh
cd "$CRISPWRIGHT_ROOT"
node scripts/verify-crisplib-avr-i2c-choices.mjs
```

The [release PR](https://github.com/CrispStrobe/crispwright/pull/2924) tracks
the installed app checks. Physical upload, electrical compatibility and
bootloader behavior remain to be verified separately.
