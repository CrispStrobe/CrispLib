# Continuous button and LED in Brickwright

Open **Circuit → Examples → CrispLib Continuous button and LED**. Select
a board and one of ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, or ACK
Pascal. Start the simulation. The LED lights while the button is pressed
and goes dark after release. The program waits for the next press after
every release.

The newer board recipes reuse the circuit and named GPIO calls from
**CrispLib Debounced button and LED**. They repeat its press and release
cycle, including [ButtonDebounce](circuit-api/gpio.md#buttondebouncestate-level-samples).
The input reads low when pressed. Three consecutive samples confirm a
change, with a requested 4 ms delay between reads. See
[GPIO arguments, return values, and examples](circuit-api/gpio.md).

| Board | Button | LED | Five language sources |
| --- | --- | --- | --- |
| Uno R3 and classic Nano | D2 | D7 | [ATmega328P GPIO](../examples/circuit/atmega328p) |
| Pico and Pico 2 | GP2 | GP13 | [Pico GPIO](../examples/circuit/pico-i2c) |
| STM32F030 and STM32G030 | PA2 | PA7 | [STM32 GPIO](../examples/circuit/stm32f030) |
| 65C02 with W65C22 | PB5 with external pull-up | PB3 | [W65C22 GPIO](../examples/circuit/via-gpio-peripherals) |
| Z80/CP/M | Buffer B3 at port 0x41 | Latch Q0 at port 0x40 | [Z80 GPIO](../examples/circuit/z80-spi) |
| micro:bit V2 | P0 | P16 on the breakout | [micro:bit recipes](microbit-v2-circuit.md) |
| STC89C52RC | P1.0 | Active-low P1.7 | [STC89 recipes](stc89-circuit.md) |

## Build or edit the sources

Each directory in the first five rows contains `gpio.bas`,
`gpio-ack.bas`, `gpio.lgo`, `gpio.cow`, and `gpio.p`.
Generate the continuous versions with
[prepare-continuous-button.py](../tools/prepare-continuous-button.py).
Pass `button-led` to the same board builder used for `gpio`. The builder
runs the generator for a standard build.

```sh
python3 tools/prepare-continuous-button.py examples/circuit/z80-spi /tmp/button-sources
tools/build-z80-circuit.sh button-led /tmp/z80-button
```

Build `logoc` with `LOGO_ENABLE_CIRCUIT=ON` from the
[CrispLogo compact C89 revision that supports FOREVER](https://github.com/CrispStrobe/CrispLogo/commit/a99d45209d19061ae7804a2566294b3a3226340c).
The [board recipes](circuit-platforms.md) list the other toolchain requirements.

For a CrispBASIC edit, open the matching circuit and paste the generated
`button-led.bas` into Code. Choose **Export CrispLib firmware project…** and
select the board’s **Continuous button and LED** profile. Build the archive
and load the resulting image back onto that circuit.
[Export and import instructions](circuit-api/README.md#load-rebuilt-firmware-onto-your-circuit)

The [Brickwright wired replayer](https://github.com/CrispStrobe/brickwright/blob/feat/crisplib-pico2-dedicated-i2c/scripts/verify-crisplib-basic-gpio.mjs)
checks three consecutive button cycles, open button and LED connections,
and power-off while the LED is lit on the eight added board routes.
[Compiler revisions, image hashes, and replay results](../reports/continuous-button-led-qualification.md)
