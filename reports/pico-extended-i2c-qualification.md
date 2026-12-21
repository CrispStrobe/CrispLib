# Native I²C examples on Pico and Pico 2

The same named device API builds for Pico (RP2040) and Pico 2 (RP2350).
Both boards use GP5 for SCL and GP4 for SDA in these examples. The replay
fixture uses an open-drain bus and checks device responses through the
simulated wiring.

| Device | Seven-bit address | What the program checks |
| --- | --- | --- |
| [DS1307 clock](../docs/circuit-api/ds1307.md) | 0x68 | Reject an invalid date and read back February 29, 2024 at 12:34:56. The test bench includes the 5 V device rail and a bidirectional level shifter. |
| [MCP23017 port expander](../docs/circuit-api/mcp23017.md) | 0x20 | Drive an LED through a resistor and read back a second pin held high by the expander’s internal pull-up. |
| [DS1621 thermometer](../docs/circuit-api/ds1621.md) | 0x48 | Start conversion, read −10.5 °C and stop conversion. If the device reports that conversion is pending, the example waits one second and retries once. |
| [ADXL345 accelerometer](../docs/circuit-api/adxl345.md) | 0x53 | Set up full-resolution measurement and read X, Y and Z together. |
| [SHT3x temperature and humidity sensor](../docs/circuit-api/sht3x.md) | 0x44 | Read −10.50 °C and 50.00% relative humidity. Device address 0x45 is empty on this bench and must return NACK. |

[Source programs in five languages](../examples/circuit/pico-i2c) · [Pico and Pico 2 I²C provider](../c/ports/rp2040/i2c_circuit.c)

## Build and replay

Use the [Pico toolchain setup](../docs/pico-i2c-device-cards.md#build-and-replay).
Set \`CRISPWRIGHT_ROOT\` to a CrispWright checkout with its simulator dependencies
installed and the LabWired WASM bundle staged for Pico 2.

Run these commands from the CrispLib checkout. Set \`device\` to a device ID
from the table, using lowercase letters.

\`\`\`sh
out=$(mktemp -d)
device=mcp23017

for board in pico pico2; do
    tools/build-pico-circuit.sh "$device" "$out/$board" "$board" || exit 1
    ext=uf2
    if [ "$board" = pico2 ]; then ext=elf; fi
    for language in crispbasic logo cowgol ack-basic pascal; do
        node tools/replay-pico-i2c-devices.mjs "$CRISPWRIGHT_ROOT" "$board" \\
            "$device" "$out/$board/$language.$ext" || exit 1
    done
done
\`\`\`

The replay checks two cold boots and two separate bus faults with SDA or SCL
held low. Each normal run checks the bus frames and leaves both GPIOs released.
The SHT3x run additionally checks the conversion wait and address NACK.

## Results

All 50 firmware images compiled and passed on their target board in the
wired simulator. ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol and ACK Pascal
each ran two cold boots and two held-bus checks for each of the five
devices on both boards. That produced 100 cold boots and 100 fault checks.
The DS1307 replay also verified the idle voltages on both sides of the
level shifter.

The [exact board pin passed upstream CI](https://github.com/CrispStrobe/cw-board/actions/runs/50805790109).

## Test configuration

| Dependency | Qualification revision |
| --- | --- |
| CrispWright replay helpers | [e870986fb6bc053931ea4373ca4d08a658b29ffa](https://github.com/CrispStrobe/crispwright/commit/e870986fb6bc053931ea4373ca4d08a658b29ffa) |
| Board simulator | [d3bad0e435b3cd442ee2a72fb77357371d478851](https://github.com/CrispStrobe/cw-board/commit/d3bad0e435b3cd442ee2a72fb77357371d478851) |
| Circuit UI parts | [c6051ef1836a9e07009799b6cf83fb2b4c8c1ab8](https://github.com/CrispStrobe/cw-circuit-ui/commit/c6051ef1836a9e07009799b6cf83fb2b4c8c1ab8) |
| Raspberry Pi Pico SDK | a1438dff1d38bd9c65dbd693f0e5db4b9ae91779 |
| ACK toolchain checkout | ccaf2df2982307aa965430d43a656c66b90bd75f |
| ARM GCC | 13.2.1 |
| LabWired WASM SHA-256 | \`0975588a1c529c7b3fcdb7d1e714637d75e4585ed76c0028e8c3e96a44fb5c46\` |

This report covers compiled firmware in the wired simulator. Installed
galleries and physical boards have separate qualification tasks.
