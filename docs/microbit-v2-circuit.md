# Native GPIO and L293D on micro:bit V2

The CrispLib provider uses the nRF52833 at 64 MHz and the six signal
terminals exposed by CrispWright's micro:bit V2 edge-connector breakout.
The GPIO API uses the edge numbers in the left column. RTC0 supplies
foreground delays from the 32.768 kHz clock.

| Edge terminal | nRF52833 GPIO |
| --- | --- |
| P0 | P0.02 |
| P1 | P0.03 |
| P2 | P0.04 |
| P8 | P0.10 |
| P12 | P0.12 |
| P16 | P1.02 |

[Micro:bit V2 schematic and pin allocation](https://tech.microbit.org/hardware/schematic/) · [Nordic GPIO registers](https://docs.nordicsemi.com/r/bundle/ps_nrf52833/page/gpio.html?section=topic) · [Nordic RTC registers](https://docs.nordicsemi.com/r/bundle/ps_nrf52833/page/rtc.html?section=topic)

[Standalone button, LED, and PWM cards](microbit-basic-gpio-cards.md)

## Wired fixtures

- **Button and LED** — Connect the button between P0 and ground. The
  program selects P0's internal pull-up. Connect P16 to an LED through a
  330 Ω resistor, with the LED cathode at ground. The example uses five
  samples at 5 ms intervals for both press and release.
- **L293D** — Connect P8 to EN1 with a 10 kΩ pull-down. Connect P12 to IN1,
  P16 to IN2, and the motor to OUT1/OUT2. The simulated bridge uses a
  separate 5 V supply and a common ground with the breakout. The named
  API disables enable before switching direction.

The simulator measures 4.305 mA through the LED while the button is
pressed. Short presses and releases are filtered. All five native images
completed forward, coast, reverse, brake, and final coast. The forward,
reverse, and brake intervals were within 0.06 ms of 120, 130, and 70 ms.
Reset during forward drive dropped enable and returned the bridge to coast.
Physical wiring and upload qualification are pending.

[GPIO, button and timing API](circuit-api/gpio.md) · [L293D API and language examples](circuit-api/l293d.md)

## Build and replay

Use `arm-none-eabi-gcc` and `arm-none-eabi-objcopy`. The build always
writes the C reference images. Set the compiler variables for the languages
you want to build.

| Environment variable | Qualified compiler | Output directory |
| --- | --- | --- |
| `CRISPBASIC` | CrispBASIC CLI `ff47fbfb`, with named Circuit C output | `crispbasic` |
| `LOGOC` | CrispLogo `3ce85fae`, compact C89 compiler with Circuit enabled | `logo` |
| `COWGOL_SOURCE` | Cowgol source checkout `c69bbcdf` | `cowgol` |
| `ACK` | ACK executable `6db2abd2` with the RP2040 Thumb toolchain installed | `ack-basic` and `pascal` |

The ACK examples reuse the Thumb toolchain with an nRF52833 boot image
and a small simulator fixture runtime. The other compiler routes generate
C and link it to the same nRF52833 provider. The compact CrispLogo button
example polls for 6,000 samples before returning.

```sh
sh tools/build-microbit-v2-circuit.sh /tmp/microbit-circuit
```

With the requested environment variables set, the output directory contains
`button-led.hex` and `l293d.hex` for each selected language. Replay each
language directory using the [LabWired WASM build from `fa992f35`](https://github.com/CrispStrobe/cw-board/releases/tag/labwired-wasm-fa992f35)
and the [bw-board breakout revision `ff6ce353`](https://github.com/CrispStrobe/cw-board/commit/ff6ce353c0d005473a31ce4dfd52d6345aff0fb8).

```sh
node examples/circuit/microbit-v2/replay.mjs \
  /path/to/bw-board /path/to/labwired_wasm.js /tmp/microbit-circuit/crispbasic
```

In **Circuit → Examples**, choose **CrispLib Continuous button and LED** or
**CrispLib L293D motor**. Select **micro:bit** and a language, then
switch to **Sim mode**. All ten cards opened their schematics and passed
the button, LED, or motor checks in local Chromium with LabWired `2edfa4d6`,
using the qualified CrispWright `94f2dc3c` GUI bundle, bw-board `8318abe9`,
and bw-circuit-ui `cc1ff08`. The motor replay checked forward, reverse,
brake, coast, and enable-pin release after leaving Sim mode.
[Gallery replay and checks](https://github.com/CrispStrobe/crispwright/blob/main/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#native-microbit-v2-gallery-replay) ·
[Hosted rollout](../PLAN.md#qualify-native-microbit-gpio-and-motor-control)
