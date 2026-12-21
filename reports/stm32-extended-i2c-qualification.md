# Native I²C examples on STM32F030 and STM32G030

Build the DS1307, MCP23017, DS1621, ADXL345 and SHT3x examples for
STM32F030F4 and STM32G030C6. The same source runs on both chips. Each bench
uses PA0 for SCL and PA1 for SDA, and the provider releases both lines
between transactions.

| Device | Seven-bit address | What the example checks |
| --- | --- | --- |
| [DS1307 clock](../docs/circuit-api/ds1307.md) | 0x68 | Reject an invalid date and write and read back February 29, 2024 at 12:34:56. A level shifter connects the 3.3 V and 5 V rails on this simulator bench. |
| [MCP23017 port expander](../docs/circuit-api/mcp23017.md) | 0x20 | Drive an LED through a resistor and read a second GPIO using the expander’s internal pull-up. |
| [DS1621 thermometer](../docs/circuit-api/ds1621.md) | 0x48 | Start a conversion and read −10.5 °C. If the device is still converting, wait and retry once. |
| [ADXL345 accelerometer](../docs/circuit-api/adxl345.md) | 0x53 | Start full-resolution measurement and read the three signed axes in one sample. |
| [SHT3x temperature and humidity sensor](../docs/circuit-api/sht3x.md) | 0x44 | Read −10.50 °C and 50.00% relative humidity. Check that the unused address 0x45 returns NACK. |

[Source programs in all five languages](../examples/circuit/stm32f030) · [STM32 I²C provider](../c/ports/stm32f030/i2c-device-circuit.c)

## Build and replay

Use the [STM32 toolchain setup](../docs/stm32-i2c-device-cards.md#build-and-replay).
Set \`CRISPWRIGHT_ROOT\` to a CrispWright checkout with the wired simulator
dependencies installed. Run from the CrispLib checkout.

\`\`\`sh
out=$(mktemp -d)
device=mcp23017

for board in stm32f030 stm32g030; do
    tools/build-stm32f030-circuit.sh "$device" "$out/$board" "$board" || exit 1
    for language in crispbasic logo cowgol ack-basic pascal; do
        node tools/replay-native-i2c-devices.mjs "$CRISPWRIGHT_ROOT" "$board" \\
            "$device" "$out/$board/$language.bin" || exit 1
    done
done
\`\`\`

All 50 device, board and language combinations compiled and passed
the wired simulator replay. The 100 cold boots checked device output,
I²C frames and bus release. A further 100 fault checks held SCL and SDA low
in separate runs. The firmware binaries ranged from 6,028 to 13,712 bytes.
For ACK EM BASIC and ACK Pascal the build also checks that the application
and its separate driver fit their 8 KiB flash regions.

| Dependency | Qualification revision |
| --- | --- |
| CrispWright replay helpers | [31a820ea5625d5089cebc3e2b01a9452da928e5c](https://github.com/CrispStrobe/crispwright/commit/31a820ea5625d5089cebc3e2b01a9452da928e5c) |
| Board simulator | [d3bad0e435b3cd442ee2a72fb77357371d478851](https://github.com/CrispStrobe/cw-board/commit/d3bad0e435b3cd442ee2a72fb77357371d478851) |
| Circuit UI parts | [c6051ef1836a9e07009799b6cf83fb2b4c8c1ab8](https://github.com/CrispStrobe/cw-circuit-ui/commit/c6051ef1836a9e07009799b6cf83fb2b4c8c1ab8) |
| ARM GCC | 13.2.1 |
| ACK toolchain checkout | ccaf2df2982307aa965430d43a656c66b90bd75f |

The [CrispWright release PR](https://github.com/CrispStrobe/crispwright/pull/2924)
tracks gallery availability and installed app checks. Physical hardware
remains outside this qualification.
