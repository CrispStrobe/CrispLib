# Native I²C examples on micro:bit V2

Build the DS1307, MCP23017, DS1621, ADXL345 and SHT3x examples for
the micro:bit V2 breakout with an nRF52833. The provider uses P0 for SCL
(nRF P0.02) and P1 for SDA (nRF P0.03), with pull-ups and open-drain GPIO.
It releases both lines between transactions. The DS1307 bench uses a
level shifter between the 3.3 V micro:bit side and the 5 V clock side.

| Device | Seven-bit address | What the example checks |
| --- | --- | --- |
| [DS1307 clock](../docs/circuit-api/ds1307.md) | 0x68 | Reject an invalid date and write and read back February 29, 2024 at 12:34:56. A level shifter connects the 3.3 V and 5 V rails on this simulator bench. |
| [MCP23017 port expander](../docs/circuit-api/mcp23017.md) | 0x20 | Drive an LED through a resistor and read a second GPIO using the expander’s internal pull-up. |
| [DS1621 thermometer](../docs/circuit-api/ds1621.md) | 0x48 | Start a conversion and read −10.5 °C. If the device is still converting, wait and retry once. |
| [ADXL345 accelerometer](../docs/circuit-api/adxl345.md) | 0x53 | Start full-resolution measurement and read the three signed axes in one sample. |
| [SHT3x temperature and humidity sensor](../docs/circuit-api/sht3x.md) | 0x44 | Read −10.50 °C and 50.00% relative humidity. Check that the unused address 0x45 returns NACK. |

[Source programs in all five languages](../examples/circuit/stm32f030) · [micro:bit I²C provider](../c/ports/microbit-v2/i2c-device-circuit.c)

The source programs also build for STM32. The library treats the numeric
bus pins as board-local identifiers, so the same 0 and 1 map to P0 and P1
on micro:bit and PA0 and PA1 on STM32.

## Build and replay

Follow the [micro:bit toolchain setup](../docs/microbit-v2-i2c-device-cards.md#build-and-replay).
Set CRISPWRIGHT_ROOT to a CrispWright checkout with the wired simulator
dependencies and LabWired WASM. Run from the CrispLib checkout.

```shell
out=$(mktemp -d)
for device in ds1307 mcp23017 ds1621 adxl345 sht3x; do
    tools/build-microbit-v2-circuit.sh "$out/$device" "$device" || exit 1
    for language in crispbasic logo cowgol ack-basic pascal; do
        node tools/replay-native-i2c-devices.mjs "$CRISPWRIGHT_ROOT" microbit-v2 \
            "$device" "$out/$device/$language/$device.hex" || exit 1
    done
done
```

All 25 Intel HEX images compiled and passed on the wired simulator.
The 50 cold boots checked device output, I²C frames and bus release.
A further 50 fault cases held SCL and SDA low in separate runs. Each
case checked the failure report and absence of an I²C transaction.

| Dependency | Qualification revision |
| --- | --- |
| CrispWright replay helper | [85ca654645948aae13e5f0023f1d3024b51e89f9](https://github.com/CrispStrobe/crispwright/commit/85ca654645948aae13e5f0023f1d3024b51e89f9) |
| Board simulator | [d3bad0e435b3cd442ee2a72fb77357371d478851](https://github.com/CrispStrobe/cw-board/commit/d3bad0e435b3cd442ee2a72fb77357371d478851) |
| Circuit UI parts | [c6051ef1836a9e07009799b6cf83fb2b4c8c1ab8](https://github.com/CrispStrobe/cw-circuit-ui/commit/c6051ef1836a9e07009799b6cf83fb2b4c8c1ab8) |
| LabWired WASM SHA-256 | 0975588a1c529c7b3fcdb7d1e714637d75e4585ed76c0028e8c3e96a44fb5c46 |
| ARM GCC | 13.2.1 |
| ACK toolchain checkout | ccaf2df2982307aa965430d43a656c66b90bd75f |

The [CrispWright release PR](https://github.com/CrispStrobe/crispwright/pull/2924)
tracks gallery availability and installed app checks. Physical hardware
remains outside this qualification.
