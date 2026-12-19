# Shift registers and seven-segment digit in CrispWright

Open **Circuit → Examples → CrispLib Shift registers and seven-segment
digit**. Choose a board and one of ACK EM BASIC, CrispBASIC, CrispLogo,
Cowgol, or ACK Pascal. Start Sim and watch the outputs.

The program calls [Shift595Write](circuit-api/74hc595.md) to latch the
bit pattern `0xA5`. It reads the 74HC165 input straps with
[Shift165Read](circuit-api/74hc165.md), then calls
[Segment595Digit and Segment595Clear](circuit-api/seven-segment.md).
The outputs show the segments for **A** before going dark. A console
message reports the result. Try moving the H input strap of the 165
to ground and restarting. The first pattern stays visible and the
console reports a bus error.

The outputs are drawn as separate segment LEDs on most boards. The
65C02 circuit uses a common-cathode digit. The two registers share the
clock. The 595 latches output on its latch edge and the 165 loads its
input straps when its load pin is low.

| Board | 595 data, clock, latch | 165 data, clock, load | Five language sources |
| --- | --- | --- | --- |
| Uno R3 and classic Nano | D6, D7, D8 | A4, D7, D10 | [ATmega328P](../examples/circuit/atmega328p) |
| Pico and Pico 2 | GP6, GP7, GP8 | GP18, GP7, GP10 | [Pico](../examples/circuit/pico-i2c) |
| STM32F030 and STM32G030 | PA0, PA2, PA1 | PA7, PA2, PA5 | [STM32](../examples/circuit/stm32f030) |
| micro:bit V2 | P0, P13, P1 | P2, P13, P8 | [micro:bit](../examples/circuit/microbit-v2) |
| STC89C52RC | P1.0, P1.2, P1.1 | P1.7, P1.2, P1.5 | [STC89](../examples/circuit/stc89) |
| 65C02 with W65C22 | PB1, PB0, PB5 | PB7, PB0, PB6 | [W65C22](../examples/circuit/via-gpio-peripherals) |
| Z80/CP/M | Latch Q1, Q0, Q4 | Buffer B3, latch Q0, Q5 | [Z80](../examples/circuit/z80-spi) |

## Build or edit the example

Find `shift-registers.bas`, `shift-registers-ack.bas`, `shift-registers.lgo`,
`shift-registers.cow`, and `shift-registers.p` in the board's source
directory. Follow the [board build recipes](circuit-platforms.md) with
the scenario name `shift-registers`. For example, on a machine configured
for Pico builds, run the following command.

```sh
tools/build-pico-circuit.sh shift-registers /tmp/pico-shifts pico
```

To edit CrispBASIC, open the matching circuit and paste its
`shift-registers.bas` into Code. Choose **Export CrispLib firmware
project…** and select the board's **Shift registers and seven-segment
digit** recipe. Build the archive and import its firmware result into the
same circuit. [Export and import instructions](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)

The [wired simulator replay](https://github.com/CrispStrobe/crispwright/blob/feat/crisplib-pico2-dedicated-i2c/scripts/verify-crisplib-gpio-peripherals.mjs)
takes the board profile, the built firmware, and the scenario
`shift-registers`. It checks the latched pattern, LED current, the
input bits and the changed input strap.
[Compiler inputs, firmware hashes, and replay results](../reports/shift-registers-workbench-qualification.md)
