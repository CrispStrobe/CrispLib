# Individual I²C devices on Pico and Pico 2

Use a build from the [Brickwright qualification branch](https://github.com/CrispStrobe/brickwright/tree/feat/crisplib-pico2-dedicated-i2c)
for these cards while the hosted release is being qualified. In that build,
open **Circuit → Examples** and search for the part number.
Choose **Pico** or **Pico 2** and one of the five languages. The card opens a
dedicated schematic and the firmware for that board. Start the simulator and
open the serial console. A successful run reports `BUS OK`.

GP5 is SCL and GP4 is SDA. The bidirectional level shifter connects the board's
3.3 V bus to each fixture's 5 V device side. Both supplies share ground. The
device-side pull-ups keep the bus idle when a peripheral is removed.

| Device reference | Address | What the example does |
| --- | --- | --- |
| [PCF8574](circuit-api/pcf8574.md) | `0x20` | Write 251 to sink P2 and light the LED. The held P0 switches the readback to 250. An unused address gives a NACK. |
| [HD44780 16×2](circuit-api/hd44780.md) | `0x27` | Write HI on row 1 and OK at column 3 on row 2 through the PCF8574 backpack. Check NACK at 0x26. |
| [DS3231](circuit-api/ds3231.md) | `0x68` | Reject seconds 60, set seconds to 12, and read the complete snapshot with a repeated START. |
| [MCP4725](circuit-api/mcp4725.md) | `0x61` | Write and read back 2048. The 5 V fixture measures 2.5 V at the DAC output. Address 0x60 gives a NACK. |
| [AT24C02](circuit-api/at24c02.md) | `0x50` | Write and read byte 91 at offset 7. Check the EEPROM write-cycle delay, repeated START, and NACK at 0x51. |

## Firmware sources

| Device | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| PCF8574 | [BASIC](../examples/circuit/pico-i2c/pcf8574-ack.bas) | [BASIC](../examples/circuit/pico-i2c/pcf8574.bas) | [Logo](../examples/circuit/pico-i2c/pcf8574.lgo) | [Cowgol](../examples/circuit/pico-i2c/pcf8574.cow) | [Pascal](../examples/circuit/pico-i2c/pcf8574.p) |
| HD44780 16×2 | [BASIC](../examples/circuit/pico-i2c/hd44780-ack.bas) | [BASIC](../examples/circuit/pico-i2c/hd44780.bas) | [Logo](../examples/circuit/pico-i2c/hd44780.lgo) | [Cowgol](../examples/circuit/pico-i2c/hd44780.cow) | [Pascal](../examples/circuit/pico-i2c/hd44780.p) |
| DS3231 | [BASIC](../examples/circuit/pico-i2c/ds3231-ack.bas) | [BASIC](../examples/circuit/pico-i2c/ds3231.bas) | [Logo](../examples/circuit/pico-i2c/ds3231.lgo) | [Cowgol](../examples/circuit/pico-i2c/ds3231.cow) | [Pascal](../examples/circuit/pico-i2c/ds3231.p) |
| MCP4725 | [BASIC](../examples/circuit/pico-i2c/mcp4725-ack.bas) | [BASIC](../examples/circuit/pico-i2c/mcp4725.bas) | [Logo](../examples/circuit/pico-i2c/mcp4725.lgo) | [Cowgol](../examples/circuit/pico-i2c/mcp4725.cow) | [Pascal](../examples/circuit/pico-i2c/mcp4725.p) |
| AT24C02 | [BASIC](../examples/circuit/pico-i2c/at24c02-ack.bas) | [BASIC](../examples/circuit/pico-i2c/at24c02.bas) | [Logo](../examples/circuit/pico-i2c/at24c02.lgo) | [Cowgol](../examples/circuit/pico-i2c/at24c02.cow) | [Pascal](../examples/circuit/pico-i2c/at24c02.p) |
 
The programs call the named peripheral bindings. The LCD program sends entire
strings. ACK BASIC, CrispBASIC, Cowgol, and ACK Pascal use the library text
function. CrispLogo uses the same LCD cursor operations and sends strings with
`print` while the LCD console is selected.

## Build and replay

Set up the [Pico SDK and compilers](pico-gpio-peripherals.md#build-and-replay).
Brickwright loads UF2 for Pico and ARM ELF for Pico 2. The Pico 2 build also writes UF2.

```sh
for device in pcf8574 hd44780 ds3231 mcp4725 at24c02; do
  tools/build-pico-circuit.sh "$device" "/tmp/pico-$device" pico
  tools/build-pico-circuit.sh "$device" "/tmp/pico2-$device" pico2
done
```

Run the verifier from Brickwright. It compares two cold boots, holds SCL and
SDA low in separate runs, and removes the target device to check address NACK.
It checks both idle rail voltages, open-drain pin release, the I²C timing, and
the device behavior shown above. Testing covers the wired simulator.

```sh
node scripts/verify-crisplib-pico-i2c-device.mjs pcf8574 /tmp/pico-pcf8574/crispbasic.uf2 --pico
node scripts/verify-crisplib-pico-i2c-device.mjs pcf8574 /tmp/pico2-pcf8574/crispbasic.elf
```

For an edited CrispBASIC program, open the matching fixture, choose **Export
CrispLib firmware project…**, and select the profile for the part. Run
`sh build.sh` from the extracted ZIP with the installed compiler and SDK.
Choose **Load rebuilt CrispLib firmware…** in the original Code project and
select `build/crispbasic-result.json`.
[Complete ZIP workflow](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)
