# 5 V I²C peripherals on micro:bit V2

Connect micro:bit V2 P0 (SCL) to LV1 and P1 (SDA) to LV2 on the
bidirectional level shifter. Connect the peripherals to HV1 and HV2.
The shifter uses the 3.3 V rail on its LV side and the 5 V rail on its
HV side, with a shared ground. In CrispLib the pin arguments are 0
and 1. The nRF52833 uses TIMER1 to pace open-drain transfers and
reports through the USB-interface UART.
[Micro:bit pin and clock guide](microbit-v2-sensor-snapshots.md) ·
[Existing level-shifted fixture and device wiring](stm32-i2c-peripherals.md)

| Device API | Address | What the example checks |
| --- | --- | --- |
| [PCF8574 GPIO expander](circuit-api/pcf8574.md) | `0x20` | Writing `0xfb` lights the LED on P2. Reading back gives `0xfb`. |
| [HD44780 16×2 LCD](circuit-api/hd44780.md) | `0x27` | The PCF8574 backpack shows `CRISP` on row 0 and `OK` at column 2 on row 1. |
| [DS3231 clock](circuit-api/ds3231.md) | `0x68` | Set seconds to 12, read the clock, and check a temperature of −10.25 °C. |
| [MCP4725 DAC](circuit-api/mcp4725.md) | `0x61` | Code 3072 produces approximately 3.75 V. |
| [AT24C02 EEPROM](circuit-api/at24c02.md) | `0x50` and `0x51` | Write 195 at byte 255. A second, write-protected device keeps 255. |

The examples initialize the LCD, position the cursor, and write a string.
ACK EM BASIC passes a string variable to `clblcd16text`. CrispBASIC and
Cowgol use their named text functions. ACK Pascal passes a packed
character array and its length. CrispLogo uses `cllcdcapture` and
`cllcdrestore` around `PRINT`. The [LCD API reference](circuit-api/hd44780.md)
shows declarations, arguments, return values, and examples.

## Build and replay

Set the compiler paths from the [micro:bit tool setup](microbit-v2-circuit.md#build-and-replay).
The build adapts the [portable examples](../examples/circuit/atmega328p) to the
micro:bit pin map and console. It writes the resulting source files to
`peripheral-source/` and an `i2c-peripherals.hex` file for each language.

```sh
tools/build-microbit-v2-circuit.sh /tmp/microbit-i2c i2c-peripherals
```

With a Brickwright checkout that includes the fixture and its simulator
dependencies, replay the firmware with this command.

```sh
for language in ack-basic crispbasic logo cowgol pascal; do
  node scripts/verify-crisplib-stm32-i2c-peripherals.mjs \
    "/tmp/microbit-i2c/$language/i2c-peripherals.hex" microbit-v2
done
```

In a build containing the gallery cards, open **Circuit → Examples** and
search for **CrispLib I²C peripherals**. Choose **micro:bit** and a language,
switch to **Sim mode**, and open the Controller's serial console for
`I2C OK`.

## Simulator qualification

The five native firmware variants passed 30 wired replay cases. All
ten cold boots reported `I2C OK` within the expected program window.
Each recorded 119 bus frames, including four repeated STARTs, and a
DAC output of 3.747 V. The verifier also checked the expander LED,
both LCD rows, the RTC data, and the two EEPROMs.

Held SCL and held SDA produced the expected error in about 7 ms in
all five languages. When the held line was released 3 ms after reset,
the first transaction began 6.03–6.11 ms after reset. The direct 3.3 V
micro:bit sensor fixture also passed a regression replay using the
shared GPIO provider.

All five Circuit Editor cards passed again in local Chromium with LabWired
`2edfa4d6`, using the qualified Brickwright `94f2dc3c` GUI bundle, bw-board
`8318abe9`, and bw-circuit-ui `cc1ff08`. Each card loaded its schematic and
native HEX, reported `I2C OK`, and showed both LCD rows, expander LED
current, DAC code 3072, the expected EEPROM byte, and write protection.
The replay also checked that both I²C lines returned high.
[Current engine assets](https://github.com/CrispStrobe/bw-board/releases/tag/labwired-wasm-2edfa4d6)
[Gallery verification](https://github.com/CrispStrobe/brickwright/blob/440d01d9/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#native-microbit-v2-5-v-i²c-peripherals)

The replay used the LabWired `8a051879` build and bw-board
`5e2e2e65534d4488b1c5b6ac2b7e87594ed759e7`. The latter follows each
channel of the bidirectional shifter for GPIO feedback while keeping
the two electrical domains separate. The supplier checks passed
and the gallery is on Brickwright GitHub `main`. Hosted verification
remains open following the failed combined publication run.
[Simulator change](https://github.com/CrispStrobe/bw-board/commit/5e2e2e65534d4488b1c5b6ac2b7e87594ed759e7) ·
[Supplier CI](https://github.com/CrispStrobe/bw-board/actions/runs/49023902216) ·
[Brickwright hosted build](https://github.com/CrispStrobe/brickwright/actions/runs/49027466263)
