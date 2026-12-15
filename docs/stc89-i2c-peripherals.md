# Native I²C peripherals on STC89C52RC

[Combined workbenches on STC89](stc89-i2c-workbenches.md).

In Brickwright, open **Circuit → Examples** and search for the part number.
Choose **STC89C52RC** and a language, then switch to **Sim mode**.
The firmware writes `BUS OK` to the serial console on a successful run.
The device pages give the named calls, arguments, errors, and examples.

Each device has its own Intel HEX image within the STC89C52RC's 8 KiB
flash. The fixtures use a 22.1184 MHz oscillator in 12T mode. Connect
P1.6 to SCL and P1.7 to SDA. Both signals have 4.7 kΩ pull-ups to
5 V and all parts share ground. The provider uses the reset
quasi-bidirectional mode. Writing one releases the strong low drive,
leaving the port's weak pull-up. A held line returns −2 after bounded
polling. A device NACK returns −3. The replays qualify the simulated
circuits. Physical-board qualification is pending.
[STC89C52RC datasheet](https://stcmicro.com/datasheet/STC89C51RC-en.pdf#page=29) ·
[I²C bus specification](https://www.nxp.com/docs/en/user-guide/UM10204.pdf)

| Device | Address | What the example checks |
| --- | --- | --- |
| [PCF8574](circuit-api/pcf8574.md) | 0x20 | Writing 251 sinks P2 and lights the LED. The held P0 input makes the readback 250. Address 0x21 gives a NACK. |
| [MCP4725](circuit-api/mcp4725.md) | 0x61 | Writing DAC code 2048 gives 2.5 V with the fixture's 5 V reference. The program reads back the code and checks a NACK at 0x60. |
| [AT24C02](circuit-api/at24c02.md) | 0x50 | Writes 91 to offset 7, waits through the write cycle, and reads it back with a repeated START. Address 0x51 gives a NACK. |
| [DS3231](circuit-api/ds3231.md) | 0x68 | Rejects seconds 60, writes seconds 12, and reads the seven clock registers in one transaction. |
| [HD44780 16×2](circuit-api/hd44780.md) | 0x27 | Initializes the display through its PCF8574 backpack, writes HI on the first row and OK at zero-based column 2 on the second, and checks a NACK at 0x26. |

## Source and build

| Device | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal |
| --- | --- | --- | --- | --- | --- |
| PCF8574 | [BASIC](../examples/circuit/stc89/pcf8574-ack.bas) | [BASIC](../examples/circuit/stc89/pcf8574.bas) | [Logo](../examples/circuit/stc89/pcf8574.lgo) | [Cowgol](../examples/circuit/stc89/pcf8574.cow) | [Pascal](../examples/circuit/stc89/pcf8574.p) |
| MCP4725 | [BASIC](../examples/circuit/stc89/mcp4725-ack.bas) | [BASIC](../examples/circuit/stc89/mcp4725.bas) | [Logo](../examples/circuit/stc89/mcp4725.lgo) | [Cowgol](../examples/circuit/stc89/mcp4725.cow) | [Pascal](../examples/circuit/stc89/mcp4725.p) |
| AT24C02 | [BASIC](../examples/circuit/stc89/at24c02-ack.bas) | [BASIC](../examples/circuit/stc89/at24c02.bas) | [Logo](../examples/circuit/stc89/at24c02.lgo) | [Cowgol](../examples/circuit/stc89/at24c02.cow) | [Pascal](../examples/circuit/stc89/at24c02.p) |
| DS3231 | [BASIC](../examples/circuit/stc89/ds3231-ack.bas) | [BASIC](../examples/circuit/stc89/ds3231.bas) | [Logo](../examples/circuit/stc89/ds3231.lgo) | [Cowgol](../examples/circuit/stc89/ds3231.cow) | [Pascal](../examples/circuit/stc89/ds3231.p) |
| HD44780 | [BASIC](../examples/circuit/stc89/hd44780-ack.bas) | [BASIC](../examples/circuit/stc89/hd44780.bas) | [Logo](../examples/circuit/stc89/hd44780.lgo) | [Cowgol](../examples/circuit/stc89/hd44780.cow) | [Pascal](../examples/circuit/stc89/hd44780.p) |

Use the [STC89 toolchain setup](stc89-circuit.md#build). The board
[provider](../c/ports/stc89/i2c-circuit.h) uses shared device code and keeps
the AT24C02 transfer in its dispatch frame to fit the 8051 stack.
ACK EM BASIC goes directly from the named CALL wrapper to the provider to
save an EM stack frame. The compact STC89 Logo AT24C02 binding validates
the fixed pin pair before packing it.

```sh
for device in pcf8574 mcp4725 at24c02 ds3231 hd44780; do
  tools/build-stc89-circuit.sh "/tmp/stc89-$device" "$device"
done
```

From Brickwright, pass the device and a built Intel HEX file to the replay.

```sh
node scripts/verify-crisplib-stc89-i2c.mjs pcf8574 /tmp/stc89-pcf8574/crispbasic/pcf8574.ihx
```

The replay repeats the cold boot, decodes the I²C frames, checks the
device's electrical state, and exercises held SCL and held SDA.

In the Code Editor, choose **Export CrispLib firmware project…** with
the matching fixture open and the CrispBASIC source in the editor.
Build the extracted ZIP with CrispBASIC, SDCC, Python 3 and Node.js.
In the original project, choose **Load rebuilt CrispLib firmware…** and
select `build/crispbasic-result.json`. The loader checks the source,
circuit, and flash range before attaching the image.
