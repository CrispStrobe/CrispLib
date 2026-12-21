# CrispLib work plan

## NES and Amiga native compilation — 14 December 2026

**NES-03 / AMIGA-04** are new named provider tasks in the [shared NES/Amiga roadmap](https://github.com/CrispStrobe/crispwright/blob/main/docs/NES-AMIGA-ROADMAP.md). CrispLib owns portable low-level guest graphics/input/audio/timing providers and ABI/catalog/bindings, not Arcade/Scratch scheduling or BASIC/Logo language semantics. Reuse C89 public API conventions, independent fixtures and existing measured Circuit/provider qualification. Keep SDL, guest-specific hardware services and language adapters separately identified.

- [ ] **RETRO-00/01 provider contract (P0).** Define explicit fixed-width signed/unsigned, buffer ownership/length, memory/endian/address space, frame clock and capabilities. Select C89-friendly ABI types compatible with 16-bit-int compilers; no implicit pointer sharing, unbounded allocations or guest dependence on SDL. Map actual services to each named machine, preserve unsupported-operation failures. Reuse the existing catalog/binding and provider receipt path, not a new monolithic SDK.
- [ ] **NES-03a — NROM graphics and controls (P0; NES-01/02 for final evidence).** Tile/CHR/palette asset contracts, nametable, bounded vblank updates, OAM sprite limits, scroll, controller and frame time; fixed RAM and ZP budget, no full framebuffer. Compile original multi-unit C fixture using the admitted MOS target; compare emulator PPU/OAM/visible frames, input trace and changed tile after an edit; negative palette/asset/size, queue overflow and out-of-budget timing cases.
- [ ] **NES-03b — Audio and language ABI (P0/P1).** Implement bounded APU tone/register/timing provider, verify actual emulated observations; preserve silence/reset and declared capabilities. Qualify separately C, CrispBASIC, CrispLogo and ACK Pascal/Modula-2 adapters when their target runtimes exist; use raw byte order/exact values and resource measurements, not inferred cross-language support.
- [ ] **AMIGA-04a — OCS bare services (P0; AMIGA-02/05; AMIGA-01 for full gate).** Base-68000 aligned big-endian ABI, chip/fast RAM ownership, bitplanes/palette/Copper, text/line/turtle or bitmap primitives, blitter and vblank/interrupt behavior. Input/controller and Paula tone/sample with bounded DMA buffers. Compare real framebuffer or chip observations and actual input/audio in vAmiga, CPU-only arithmetic in ACK Musashi separately. Record size/stack/chip RAM and worst observed frame/cycles; refuse invalid buffers, unsupported modes, overbudget operations.
- [ ] **AMIGA-04b — OS-friendly and language adapters (P1; AMIGA-03/07/08).** Do not take bare-metal interrupt/display ownership under AmigaOS. Add named OS adapter only after real library calls and memory/audio/video lifecycle pass; qualify C89/C99, BASIC/Logo and ACK language bindings one by one. Evaluate ACE MPL components only with pinned source and file obligations; no adoption by name alone.
- [ ] **RETRO-04 — Release and consumer evidence.** Original assets, exact compiler/SDK/core/ROM/provider pins and notices; native and WASM compiler artifacts, real guest execution, frame/audio/input/byte traces, 42->48 edit, resource and failure receipts. Register only proven target/language combinations in catalog; keep old vectors and Circuit regressions green. CrispWright adopts immutable release/pin and verifies actual use; no inferred physical hardware support.

CrispLib owns the portable C89 and standalone classical Pascal providers, their bindings and SDK packages. Compiler changes belong in the language repositories. CrispWright owns the installed editor and simulator. [Completed work and execution reports](HISTORY.md)

## Start here

**CLIB06/16 — CRC-16 qualification inputs.** The nine-consumer inventory and stale-receipt regression are implemented in `work/crc16-qualification-inputs`. Require fresh passing CI on that revision before closing. Next, repeat for [search](abi/modules/search.json) and [sort](abi/modules/sort.json) in separate increments.

From the repository root, check the starting revision before editing. The second command validates catalog metadata. Run the affected [workflow commands](.github/workflows) to produce fresh evidence, then validate it with `--require-all --evidence PATH` (combined records from the same revision). Historical reports are evidence for their original revision, not this one.

```sh
python3 tools/generate-ack-bindings.py --check
python3 tools/check-catalog.py
python3 tests/catalog/test-coverage.py
```

## Merged work and remaining qualification

| Merged work | Next action |
| --- | --- |
| [Five-module PR #12](https://github.com/CrispStrobe/CrispLib/pull/12) merged CRC-8, Gregorian month length, GCD, hex encoder, and population count. The superseded PRs #17, #18, #20 and #21 are closed. | Check the installed CrispWright worker against the merged provider and reuse any matching qualification receipts before scheduling a rebuild. |
| [Base64 decoder pin repair #19](https://github.com/CrispStrobe/CrispLib/pull/19), [ceiling division #25](https://github.com/CrispStrobe/CrispLib/pull/25) and [packed BCD #27](https://github.com/CrispStrobe/CrispLib/pull/27) | Merged into `main`. Retain the immutable installed-worker replays for the individual frontends. The combined 18-module worker replay passed in both offline consoles. |

## Next deliverables

| Task | Finish when |
| --- | --- |
| **Package the hex codecs offline** (CLIB02/03/13/15). Package both C providers, headers, Pascal sources, descriptors and notices. | Two clean builds produce identical contents. From a relocated unpacked SDK, C and Pascal each encode two bytes and decode them back. Removing a provider or changing a file yields a diagnostic naming the affected input. |
| **Measure adapter workspace** (CLIB05/08/16). Start with the INI binding on EM22 and CP/M-80. Measure GCD and its division helper on zero and a longest remainder chain. | Record stack high-water marks for the baseline, direct C caller and language adapter separately. Report static workspace, exact capacity and the first rejected input. [Existing stack probes](tools/measure-ini-stack.py) |
| **Verify signed comparison on 8080** (CLIB04/12). Run the [sort reproducer](docs/sort-ack-cowgol.md#executed-coverage) in ACK with −32768 and 32767 in both orders. | Branches and stored Boolean results agree on the 8080 runner. Rerun the CrispLib sort and search fixtures before retiring the sign guard. |
| **Finish Gregorian date validation** (CLIB02/03/05). Continue #24, do not implement a duplicate. | All nine callers agree on month ends, leap-century boundaries and invalid year, month and day values. |

## Circuit peripherals for the five language consumers

The [named peripheral API guide](docs/peripheral-apis.md) links to the TCS34725
quick start, the STM32 HD44780 20×4 text, [STM32 L293D motor control](docs/stm32-l293d.md),
and buffered OLED text on [SSD1306](docs/stm32-ssd1306.md) and
[SH1106](docs/stm32-sh1106.md). These have simulator coverage in all five
languages. The Pico examples expose the same [named motor operations](docs/pico-l293d.md)
and [20×4 text interface](docs/pico-lcd20.md).

### DS1307, DS1621, ADXL345, MCP23017 and SHT3x

- [x] Add portable drivers and strict C89 protocol checks for the five devices.
  Record registers, units, errors and source paths in the [I²C driver guide](docs/i2c-device-drivers.md).
- [x] Add CrispBASIC source bindings and verify all five command sequences in
  the interpreter with a scripted transport.
- [x] Add named calls and a device-page example for each operation in all
  five Circuit consumers.
- [x] Add selectable examples for Circuit and Code and qualify the hosted
  programs. The [qualification report](reports/extended-i2c-circuit-qualification.md)
  records 250 board/language runs, 25 Uno gallery programs and the 100-check seated replay.
- [ ] Qualify Stop during a pending measurement. Done when each simulator
  route releases the clock and I²C lines and runs a new sample after Stop.
- [x] Compile native firmware for all five languages and replay it on Uno R3
  and classic Nano. The [ATmega328P qualification report](reports/atmega328p-extended-i2c-qualification.md)
  records 50 combinations with cold boots and held-bus tests.
- [x] Compile native firmware for all five languages and replay it on Pico
  and Pico 2. See the [Pico and Pico 2 qualification report](reports/pico-extended-i2c-qualification.md).
- [x] Compile native firmware for all five languages and replay it on
  STM32F030F4 and STM32G030C6. See the [STM32 qualification report](reports/stm32-extended-i2c-qualification.md).
- [x] Compile native firmware for all five languages and replay it on
  micro:bit V2. The [micro:bit qualification report](reports/microbit-extended-i2c-qualification.md)
  records 25 firmware routes, 50 cold boots and 50 held-bus cases.
- [ ] Publish the five native fixtures in the Circuit and Code galleries.
  Done when Uno R3, classic Nano, Pico, Pico 2, STM32F030, STM32G030 and micro:bit V2 each
  offer every language, Run starts the chosen firmware, and the exact
  installed release passes the wired replay.
- [ ] Qualify native firmware on the remaining targets. Done for each target
  after compiling all offered languages and checking bus transactions and
  device output in its simulator. Track physical evidence separately.

### Circuit delivery tasks

Do the firmware round trip and device documentation together. Then close
the AVR language gaps and qualify the micro:bit and STC89 routes
independently. The CrispWright plan owns the editor workflow and release
checks. [Firmware round trip, app intake, and publication](https://github.com/CrispStrobe/crispwright/blob/main/PLAN.md#circuits-instruments-and-crisplib-peripherals--notes)

#### Put board and language coverage on each device page

**Scope.** Cover every entry in the [Circuit device reference](docs/circuit-api/README.md#device-reference).
Use a shared, versioned set of qualification records to populate a compact
coverage table on each device page. Keep platform guides for wiring,
toolchains and replay commands. Keep the public API, language examples,
and coverage together on the device page.

**Definition of done**

- [ ] Every README entry opens its device page. Each page gives setup, function signatures, arguments, ranges and units, return values and errors, and complete examples for ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, and ACK Pascal on the routes that support the API.
- [ ] Each coverage row names the exact device variant, board profile and language. It distinguishes hosted Circuit execution, native firmware simulation, and physical measurements. Mark pending combinations with the missing compiler, provider, or replay.
- [ ] Each qualified row points to an execution record with the compiler, provider, and simulator revisions. The generated docs pass their consistency and link checks. Replay the published quick starts through their documented routes, including whole-string LCD output and named L293D operations.
- [x] Run the 20 hosted device-page programs through the wired Uno simulator in all five languages. Check exact console results and drive release on exit. Check measured GPIO and PWM timing, display and EEPROM contents, DAC voltage, servo pulses, and motor rotation against the authored fixtures. [100 quick-start results](docs/circuit-api/README.md#tested-quick-starts)
- [ ] A reader can answer whether a given board and language can run the part from its device page and reach the required wiring or build recipe in one link.

[Device page index](docs/circuit-api/README.md) · [Platform profiles and build commands](docs/circuit-platforms.md)

#### Qualify native ACK EM BASIC and ACK Pascal on Uno and Nano

**Scope.** Complete the native ATmega328P startup, runtime and CrispLib
provider link for both ACK consumers on the Uno R3 and classic Nano.
Start with named GPIO and L293D routines on the existing wired motor
fixture. Use the existing native CrispBASIC, CrispLogo and Cowgol runs
as regression baselines. Additional AVR devices and bus peripherals
can follow this task.

The ACK qualification build now initializes the ATmega328P stack, data and
BSS, writes to UART0 and runs the same named L293D program from both ACK
frontends. The headless test on Uno R3 and classic Nano measured all motor
phases, enable ordering, and release within 8.23 ms of Timer 1 stopping.
CrispBASIC, CrispLogo, and Cowgol passed the same test on both boards.
[ACK sources, flash and SRAM measurements, and replay](https://github.com/CrispStrobe/ack/tree/5f3747592/plat/atmega328p#wired-l293d-motor-probe)

**Definition of done**

- [x] Compile the named L293D fixture with both ACK consumers into resettable ATmega328P images. Record the compiler and provider revisions, flash and static SRAM, and motor timings on both profiles.
- [x] Run both ACK consumers and the three existing native consumers on Uno and Nano. Check two cold boots, forward and reverse motion, coast and brake, enable low during direction changes, and Coast on Timer 1 failure.
- [x] Publish the qualified Circuit gallery cards and verify the package against the checked HEX images and board profiles. [CrispWright release #2688](https://github.com/CrispStrobe/crispwright/pull/2688)
- [ ] Register the ATmega328P target in the ACK driver and qualify its ordinary BASIC and Pascal runtimes. Add an independent GPIO input/readback program, record the stack budget in both runtimes, and document the board bootloader limits for physical uploads.

[ACK PR #324](https://github.com/CrispStrobe/ack/pull/324) merged.
ACK `9d377c8` rebuilt the L293D and eight native Stop examples in both
ACK languages. All 36 wired replays passed on Uno and Nano. The ACK
fixture builds and the ordinary runtime qualification have separate
acceptance tasks. [Build revisions and replay results](https://github.com/CrispStrobe/crispwright/blob/6cebc7ed47b2130de7eebb29b0e854acc7df11a7/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#native-compiler-rebuilds-for-stop-and-motor-examples)

#### Extend native Uno and Nano bus firmware to both ACK consumers

**Scope.** Run the existing 16 MHz [ATmega328P SPI and I²C fixture](docs/atmega328p-spi-sensors.md)
from ACK EM BASIC and ACK Pascal on Uno R3 and the classic Nano. The five
devices are MAX7219, MCP3008, BH1750, AS5600, and SSD1306. Reuse the
qualified bus provider and the device APIs already used on other boards.

**Definition of done**

- [x] Compile and link the bus provider with the ACK AVR backend. Qualify indirect C calls with integer and long results, static and assigned function pointers, and local symbol addresses across a 256-byte link boundary. Verify the UART receipt reads the intended flash string.
- [x] Build examples in both ACK languages using the named APIs. Record the compiler and provider revisions, flash and SRAM measurements, and the startup and console runtime requirements for the fixture.
- [x] Cold-boot each language twice on each board. Verify the matrix rows, ADC results, I²C receive data and NACK cleanup, OLED framebuffer, SPI chip selects and edge timing, and rejection of the first ADC measurement with MISO disconnected.
- [x] Add all five native variants to the Uno/Nano picker. Test both chips in Chromium and update the five device pages and the platform matrix. [CrispWright gallery PR](https://github.com/CrispStrobe/crispwright/pull/2695)
- [ ] Publish the installed gallery after the required supplier CI passes.

[Firmware measurements and five-consumer replays](docs/atmega328p-spi-sensors.md#ack-avr-qualification-status)

#### Qualify the 5 V I²C peripheral fixture on Uno and Nano

**Scope.** Run PCF8574, HD44780 16×2, DS3231, MCP4725, and AT24C02 over A5/A4
on Uno R3 and classic Nano. Reuse the ATmega328P open-drain pin provider and
named device APIs.

**Definition of done**

- [x] Build standalone HEX images in all five languages and use whole-string LCD output. Document the 5 V pull-ups, addresses, timer reservation, and fixture runtime.
- [x] Replay two cold boots per language and board. Check the LCD rows, expander LED, clock, DAC voltage, protected EEPROM, NACK, repeated START, and timeout and recovery for each held wire.
- [x] Qualify the five Circuit gallery cards with schematic previews and the Uno/Nano picker in Chromium.
- [x] Merge the cards into CrispWright main after the pinned bw-board CI passes. [CrispWright release PR](https://github.com/CrispStrobe/crispwright/pull/2695)
- [ ] Verify the published CrispWright build.

[Wiring, device APIs, firmware and replay](docs/atmega328p-i2c-peripherals.md)

#### Qualify five I²C sensor snapshots on Uno and Nano

**Scope.** Run the named TCS34725, INA219, MPU6050, VEML7700, and SGP30
APIs over A5/A4 on Uno R3 and classic Nano. Use the existing sensor drivers
and the ATmega328P open-drain pin provider with a 3.3 V pull-up rail.

**Definition of done**

- [x] Build all five consumer programs as native ATmega328P HEX images. Keep the fixture source on named sensor calls and record flash and SRAM use.
- [x] Check two cold boots on both boards, all five sensor wire receipts, VEML7700 clock limits, acquisition delays, and cache cleanup after NACK, wrong ID, unreadiness, and either CRC failure.
- [x] Qualify the five Circuit gallery cards with a schematic, both board choices, and the visible UART receipt in Chromium. Link the five device pages and merge the batch. [CrispWright PR #2703](https://github.com/CrispStrobe/crispwright/pull/2703)
- [ ] Verify the [published CrispWright build](https://github.com/CrispStrobe/crispwright/actions/runs/49003307276).

[Wiring, device APIs, source programs and replay](docs/atmega328p-sensor-snapshots.md)

#### Qualify native micro:bit GPIO and motor control

**Scope.** Select the exact micro:bit revision and matching CPU simulator.
Provide board startup, logical pin mapping, GPIO and monotonic timing for a
wired button/LED and L293D. Start with these parts. I²C, SPI, PWM extensions,
and additional micro:bit revisions get their own qualification.

**Definition of done**

- [x] Publish the supported revision, clock, pin map, simulated wiring, and firmware recipes. [Native micro:bit V2 wiring and builds](docs/microbit-v2-circuit.md)
- [x] Boot native images from all five consumers in the wired replay. Verify button readback and debounce, LED current, L293D forward, reverse, coast and brake, enable ordering, and release after reset under load.
- [x] Run all ten native GPIO and L293D cards in the installed local Circuit gallery with schematic previews, named firmware and simulated output. [Button, LED and motor replay](https://github.com/CrispStrobe/crispwright/blob/main/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#native-microbit-v2-gallery-replay)
- [ ] Verify those cards on the published CrispWright site.

#### Qualify the five I²C sensors on micro:bit V2

**Scope.** Run the same named TCS34725, INA219, MPU6050, VEML7700, and SGP30
examples in all five consumers on the nRF52833 breakout. Use edge P0
as SCL and P1 as SDA, with two 4.7 kΩ pull-ups to the 3.3 V rail and common
ground. The prototype uses TIMER1 and reports through the USB-interface
UART. [Nordic TIMER register reference](https://docs.nordicsemi.com/r/bundle/ps_nrf52833/page/timer.html?contentId=xjIUXoUpcxJ9KsOADNL4mQ) ·
[micro:bit V2 board and UART mapping](https://docs.labwired.com/boards/microbit-v2/)

**Definition of done**

- [x] Compile the five named programs as native nRF52833 HEX files.
- [x] Qualify TIMER1 against board time and GPIO direction and latch publication at SDA ACK transitions. Use the same stepping path in the CLI and the Circuits Editor.
- [x] Pass two cold boots and four sensor fault cases per language. Check all five wire responses, acquisition waits, clock periods, NACK cache clearing, and high-impedance idle lines.
- [x] Verify all five gallery cards and UART receipts in Chromium with the qualified candidate engine. Update the device pages and README.
- [x] Publish the deterministic LabWired build. [LabWired release](https://github.com/CrispStrobe/cw-board/releases/tag/labwired-wasm-8a051879)
- [x] Pass the [bw-board release evidence](https://github.com/CrispStrobe/cw-board/actions/runs/49015803146) and merge both verified pins in CrispWright. [CrispWright main](https://github.com/CrispStrobe/crispwright/commit/6598eb9db643d6d12d286069b63a545b76bd43fe)
- [ ] Verify the hosted Circuit gallery after the [combined publication run](https://github.com/CrispStrobe/crispwright/actions/runs/49027466263).

The original replay saw a 45.01 ms TCS34725 wait for a requested 180 ms,
and a false SDA-high event while the GPIO output latch was low. The
backported TIMER ratio correction restores the wait. The GPIO bridge
samples direction and the output latch together at bounded steps on
the actual I²C nets. Ten cold boots and twenty injected faults passed.
The VEML7700 clock periods measured 13.5–14.5 µs and the SGP30 wait
was 25.015 ms. The existing micro:bit button/LED and motor fixtures also
passed with the candidate engine.

[Build commands, exact simulator revisions, named APIs and example sources](docs/microbit-v2-sensor-snapshots.md)

#### Qualify five 5 V I²C peripherals on micro:bit V2

**Scope.** Run PCF8574, HD44780 16×2, DS3231, MCP4725, and AT24C02
from all five native consumers on the nRF52833. Use P0/P1 on the
3.3 V side of the bidirectional shifter and the peripherals on its 5 V
side. Reuse the qualified TIMER1 and open-drain pin provider.

**Definition of done**

- [x] Build all five native firmware variants with named device APIs and whole-string LCD output. Link the pin map, sources and build recipe from the device pages.
- [x] Verify GPIO feedback through matching shifter channels, including a disconnected-channel case and the existing direct 3.3 V route.
- [x] Replay two cold boots and held and released SCL/SDA per consumer. Check the two supply domains, ACK/NACK, repeated START, LCD rows, expander LED, clock, DAC voltage, and EEPROM write protection.
- [x] Open each native card with its schematic in Chromium and verify its serial receipt and device state.
- [x] Pass the exact supplier CI and pin the qualified engine on CrispWright main.
- [ ] Verify the five hosted examples against the pinned firmware. [Hosted build](https://github.com/CrispStrobe/crispwright/actions/runs/49027466263)

[Wiring, named device APIs, firmware and replay](docs/microbit-v2-i2c-peripherals.md)

#### Qualify the mixed SPI and I²C fixture on micro:bit V2

**Scope.** Run MAX7219, MCP3008, BH1750, AS5600, and SSD1306 on the
nRF52833 from ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, and ACK
Pascal. Reuse the qualified P0/P1 I²C bus and the existing device APIs.
Choose an edge-pin map for SPI mode 0 and independent chip selects.
[Reference fixture and APIs](docs/atmega328p-spi-sensors.md)

**Definition of done**

- [x] Document GPIO direction, voltage rails, timing, chip select polarity, and the edge pins reserved by the micro:bit board. Build native HEX from each of the five named API examples.
- [x] Cold-boot every HEX twice in the wired simulator. Check SPI edges and chip selects, MAX7219 matrix rows, MCP3008 conversion, BH1750 lux, AS5600 angle, and the SSD1306 framebuffer.
- [x] Disconnect MISO and hold SCL and SDA separately. Check the failure receipts and run the complete fixture after releasing SCL.
- [x] Reproduce the SDA release failure and replay recovery with all five native firmware variants against the simulator fix.
- [x] Pin the SDA recovery fix after its [supplier CI](https://github.com/CrispStrobe/cw-board/actions/runs/49034505654) passes.
- [x] Replay all 35 wired cases against LabWired `71be0f25` after the engine update. [Per-consumer simulator results](docs/microbit-v2-spi-sensors.md#simulator-qualification)
- [x] Open and run five Circuit cards with schematic previews in Chromium. Link the device pages to the firmware and simulator evidence.
- [x] Pass the initial supplier checks and merge the five cards into CrispWright main.
- [x] Reproduce the Controller fullscreen failure from the [combined build](https://github.com/CrispStrobe/crispwright/actions/runs/49027466263) and verify that the CHIP-8 screen fills the viewport while keyboard and mouse input still reach the guest.
- [x] Qualify the ESP32-S3 flash and ESP32-S040 touch journeys in local Chromium with the pinned LabWired engine. Record the retained fixture release, executing engine, served assets, ROM hashes, guest output, and touch frames. [Local browser results](https://github.com/CrispStrobe/crispwright/blob/main/docs/ESP32-S3-4848S040-PLAN.md#local-browser-replay-on-labwired-71be0f25)
- [x] Pass the local gate coverage, scope rearm, and wait census tests on CrispWright. Rerun the five groups of native micro:bit V2 Circuit cards using the pinned engine in Chromium. [All 25 card results](https://github.com/CrispStrobe/crispwright/blob/main/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#native-microbit-v2-gallery-replay)
- [ ] Use one combined publication run, confirm the deployed commit, and open and run all five mixed-bus cards on that deployment.

[Wiring, APIs, build and replay](docs/microbit-v2-spi-sensors.md)

#### Qualify the five I²C sensors on Z80 / CP/M

**Scope.** Run the named TCS34725, INA219, MPU6050, VEML7700, and SGP30
APIs on the 7.3728 MHz latch board from all five languages. Reuse the
`$40` output latch, `$41` input buffer, and 3.3 V open-drain bus.

**Definition of done**

- [x] Build all five native CP/M programs and document the pin map, sources, and device APIs.
- [x] Verify two cold boots and four injected faults per language on the wired Z80. Check the sensor bytes, repeated starts, NACK recovery, bus idle levels, and acquisition timing.
- [x] Add all five Circuit gallery cards with schematics to CrispWright main and verify their CP/M programs in Chromium. [Gallery source](https://github.com/CrispStrobe/crispwright/commit/beb1cf35)
- [ ] Verify the hosted Circuit gallery after the [combined publication run](https://github.com/CrispStrobe/crispwright/actions/runs/49027466263).

The generic GPIO callbacks produced roughly 0.9 ms clock periods. The
timed latch transport measured 27.3–46.4 µs on VEML7700 transfers and
25.631 ms between the SGP30 command and read. [Z80 wiring and replay](docs/z80-sensor-snapshots.md)

#### Qualify five 5 V I²C peripherals on Z80 / CP/M

**Scope.** Run the PCF8574 GPIO expander, HD44780 16×2 display, DS3231,
MCP4725, and AT24C02 on the 7.3728 MHz latch board. Reuse its timed
`$40` output and `$41` readback transport with 5 V pull-ups. Use the
public device APIs in all five consumers and document whole-string LCD
output in each language.

**Definition of done**

- [x] Build all five native CP/M programs from the published sources and pin map.
- [x] Pass cold boots, NACK and repeated START checks, held and released SCL and SDA, LCD text, expander LED current, clock result, DAC voltage, and EEPROM write protection.
- [x] Open the five native programs from Circuit → Examples in Chromium. Check the schematic, LCD text, other device states, and console result. [CrispWright main](https://github.com/CrispStrobe/crispwright/commit/1cbc6ec3a2e77d74a342ea2af184b16de9a935bd)
- [x] Link the device coverage and source guide from the CrispLib README. [Z80 I²C guide](docs/z80-i2c-peripherals.md)
- [ ] Verify the hosted examples after the [combined publication run](https://github.com/CrispStrobe/crispwright/actions/runs/49027466263).

#### Qualify native STC89C52RC GPIO and motor control

**Scope.** Provide startup, GPIO and timing on the STC89C52RC CPU simulator
and wired button/LED and L293D fixtures. Document the clock, serial
diagnostic settings and pin electrical behavior used by the examples.

The first [ACK Pascal wired pilot](docs/stc89-button-led.md) passed.
It uses Turbo51 SFR access and Timer 0 to validate the native compiler,
input pin behavior and LED current. The [named STC89 provider](docs/stc89-circuit.md) now passes
wired GPIO, button, timing, and L293D replay in ACK Pascal, ACK EM BASIC,
CrispBASIC, CrispLogo, and Cowgol. The ACK Pascal gallery cards are published.

**Definition of done**

- [x] Build and run native ACK Pascal, ACK EM BASIC, CrispBASIC, and Cowgol firmware within the STC89C52RC flash budget. [Compiler and memory measurements](docs/stc89-circuit.md)
- [x] Compile CrispLogo with the MCS-51 integer profile and pass both named Circuit replays within the STC89C52RC flash and RAM budgets.
- [x] Rebuild the STC89 combined GPIO and motor workbench and eight Stop cards with the merged MCS-51 compiler from [CrispLogo PR #88](https://github.com/CrispStrobe/CrispLogo/pull/88). All nine images reproduced the shipped bytes and passed the wired test. [Build revisions and replay results](https://github.com/CrispStrobe/crispwright/blob/6cebc7ed47b2130de7eebb29b0e854acc7df11a7/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#native-compiler-rebuilds-for-stop-and-motor-examples)
- [x] Rebuild the standalone STC89 GPIO, button/LED, PWM, and L293D cards with the merged MCS-51 compiler. Record the image hashes, flash and SRAM budgets, and card-specific wired checks. [Build and replay results](https://github.com/CrispStrobe/crispwright/blob/287b787266c9cc946630ac63c330c123f56c0538/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#standalone-gpio-display-and-sensor-rebuilds)
- [x] Rebuild the shared standalone GPIO, display, and first sensor cards in both ACK languages for Uno and Nano and in CrispLogo for STC89. Run each card against its board-specific schematic and record the per-image compiler and SDK. [40 image build records](https://github.com/CrispStrobe/crispwright/blob/287b787266c9cc946630ac63c330c123f56c0538/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#standalone-gpio-display-and-sensor-rebuilds)
- [x] Rebuild the remaining Uno/Nano ACK and STC89 CrispLogo cards for shift registers, seven-segment digit, keypad, SPI, and I²C. The batch added 71 compiler build records and passed 124 wired gallery routes, including five shared PCF8574 recovery fixtures. [Build revisions and replays](https://github.com/CrispStrobe/crispwright/blob/fe1fdd33ed7e8a416d944e6abf222723346c24f8/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#remaining-avr-and-stc89-native-device-firmware)
- [x] Rebuild the first 39 Pico, Pico 2, and micro:bit V2 Circuit examples with the installed CrispBASIC SDK. The shared GPIO, motor, PWM, bus workbench, SSD1306 Stop, and servo Stop choices passed wired replay. [Firmware build and replay results](https://github.com/CrispStrobe/crispwright/blob/d9d14297de9a089c3b62f2b10e6350c8f3839636/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#crispbasic-rebuilds-for-pico-pico-2-and-microbit-v2)
- [x] Rebuild the remaining 99 CrispBASIC device images on Pico, Pico 2, and micro:bit V2. The simulator replay covers the standalone devices, Stop cards, and each shared PCF8574 recovery circuit. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/a8555b5b57b0de6efa280d02c3fa8f66316206bd/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-crispbasic-device-rebuilds-for-pico-and-microbit)
- [x] Rebuild the 92 STM32F030 and STM32G030 CrispBASIC gallery images and record their compiler and binary hashes. All 94 wired gallery routes passed, including GPIO, motor, display, sensor, Stop, and PCF8574 recovery fixtures. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/8fb6b7dfeb4186e8920bac2b6e2dbe611c38346a/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-crispbasic-device-rebuilds-for-stm32)
- [x] Rebuild the 92 CrispBASIC gallery images for Z80/CP/M and 65C02/W65C22. Confirm the CP/M load address, Eater ROM map, and all 94 wired routes. Record the compiler and image hashes. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/98c018e48e3d70045958dc5afd13dd20d26de84f/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-crispbasic-device-rebuilds-for-z80-and-65c02)
- [x] Rebuild the remaining 92 Uno/Nano and STC89 CrispBASIC gallery images. Verify all 141 wired routes, including Stop and recovery, and record the compiler, binary hashes, and board memory usage. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/effac6e1b3718623f17eeabf221a3497431ad7a4/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-crispbasic-device-rebuilds-for-uno-nano-and-stc89)
- [x] Rebuild the 92 CrispLogo images for Uno/Nano and Eater 65C02. Verify all 141 wired routes and record the compiler, SDK, image hashes, and memory limits. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/a1c3f2f12e40fe8a74793fb73c73564c43728d5a/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-crisplogo-device-rebuilds-for-uno-nano-and-eater)
- [x] Adopt compact C89 `forever` in CrispLogo main and rebuild the 92 STM32F030 and STM32G030 CrispLogo images. Verify all 94 wired routes and record the compiler, SDK, hashes, reset vectors, and memory limits. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/7bcec82b6f684ec98abeef958e37b7b8d6e0de6e/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-crisplogo-device-rebuilds-for-stm32)
- [x] Rebuild the 92 Pico and Pico 2 CrispLogo images from the main compiler. Verify 94 wired routes, RP2040 UF2 boot placement, and RP2350 ELF load and entry addresses. Record the toolchain revisions and image hashes. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/fd6ed360648b03c95ccc16193ac061ab1d0d06bc/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-crisplogo-device-rebuilds-for-pico-and-pico-2)
- [x] Rebuild the remaining 92 CrispLogo images for micro:bit V2 and Z80 CP/M. Verify 94 wired routes, the HEX and COM load maps, and the Z80 port assignments. Record build revisions and hashes. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/52c4e74c6988a4dc00acf8dd5a483f2bfbd7e802/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-crisplogo-device-rebuilds-for-microbit-v2-and-z80)
- [x] Rebuild the 92 Cowgol images for Uno/Nano and STC89C52RC. Verify 141 wired routes, including Stop and I²C recovery. Record compiler, target tools, SDK, memory limits, and hashes. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/67fb08d37683bfab6fdc80efb889dc6834c478ec/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-cowgol-device-rebuilds-for-uno-nano-and-stc89)
- [x] Rebuild 92 Cowgol images for STM32F030 and STM32G030. Verify 94 wired routes, including Stop and I²C recovery. Record build revisions, reset vectors, initial stack, flash and RAM ranges, and firmware hashes. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/522131ce54f94de065addef05d072320cb1b1f83/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-cowgol-device-rebuilds-for-stm32f030-and-stm32g030)
- [x] Rebuild 92 Cowgol images for Pico and Pico 2. Verify 94 wired routes, including Stop and I²C recovery. Record build revisions, image hashes, the Pico UF2 boot layout, and the Pico 2 ELF load and entry addresses. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/7f4020abd60d5d2aaeb94a4b636aff80c6dd3f8b/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-cowgol-device-rebuilds-for-pico-and-pico-2)
- [x] Rebuild 92 Cowgol images for micro:bit V2 and Z80 CP/M. Verify 94 wired routes, including Stop and I²C recovery. Record build revisions, reset vectors, the CP/M memory and I/O port maps, and hashes. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/d0aa7324c3e9edb8c2d219d496bcae0cd0221f0a/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-cowgol-device-rebuilds-for-microbit-v2-and-z80)
- [x] Rebuild the remaining 46 Cowgol ROMs for Eater 65C02 and W65C22. Verify all 47 wired routes, including Stop and I²C recovery. Record compiler, SDK, target tools, interrupt vectors, the 32 KiB ROM and W65C22 maps, and hashes. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/ca0f6d97d846c7521e25cc0144253b4db6ff1601/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-cowgol-device-rebuilds-for-eater-65c02)
- [x] Rebuild 92 ACK EM BASIC and ACK Pascal ROMs for the G-Pascal 65C02 and W65C22 fixture. Verify all 94 wired routes, including Stop and I²C recovery. Record compiler, SDK and binary revisions, reset vectors, the ROM/RAM decode, and the W65C22 at `$7FF0`. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/c8ca150ea15695b4042b1a545c9d3833a2e941cc/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-g-pascal-65c02)
- [x] Rebuild 92 ACK EM BASIC and ACK Pascal COM images for Z80 CP/M. Verify all 94 wired routes, including Stop and I²C recovery. Record build revisions, hashes, the COM and BSS bounds below BDOS, and ports `$40` and `$41`. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/f9e8fc871ce87056e8cdfb4ffab38eaf54bd1dbc/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-z80-cpm)
- [x] Rebuild 92 ACK EM BASIC and ACK Pascal HEX images for micro:bit V2. Verify all 94 wired routes, including Stop and I²C recovery. Record build revisions, image hashes, the nRF52833 reset vector, and the flash and SRAM map. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/d42f54a244ae65d165dad60dd3a605fb3db99c55/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-microbit-v2)
- [x] Rebuild 92 ACK EM BASIC and ACK Pascal images for STM32F030. Verify all 94 wired routes, including Stop and I²C recovery. Record build revisions, hashes, reset vectors, the flash and RAM bounds, and the Thumb peripheral provider map. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/1e542c6c3bf705b612378580d08405bad94275ea/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-stm32f030)
- [x] Rebuild 92 ACK EM BASIC and ACK Pascal images for STM32G030. Verify all 94 wired routes, including Stop and I²C recovery. Record build revisions, hashes, reset vectors, the flash and RAM bounds, and the Thumb peripheral provider map. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/05aabd00c8f132fedc10295372fa24438f54a7b4/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-stm32g030)
- [x] Rebuild 92 ACK EM BASIC and ACK Pascal gallery images for Pico. All 94 wired routes passed, including Stop and I²C recovery. [Build revisions, flash and SRAM bounds, and simulator results](https://github.com/CrispStrobe/crispwright/blob/1c213b3a1f3040373f367cf64a28540c1c9ed631/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-pico-rp2040)
- [x] Rebuild 92 ACK EM BASIC and ACK Pascal images for Pico 2. All 94 wired routes passed, including Stop and I²C recovery. [Build revisions, ELF and UF2 load maps, and simulator results](https://github.com/CrispStrobe/crispwright/blob/f744ac403fa35d286dc6a55ea84d7eeaed12d154/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-pico-2-rp2350)
- [x] Rebuild 92 ACK EM BASIC and ACK Pascal HEX images for STC89C52RC. All 94 wired routes passed, including Stop and I²C recovery. [Build revisions, flash and RAM bounds, and simulator results](https://github.com/CrispStrobe/crispwright/blob/77d19fc561707d05c8aa5e8bf4fb86079c1279be/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-stc89c52rc)
- [x] Integrate the two-panel MAX7219 Uno/Nano gallery card and the board pin from [PR #2814](https://github.com/CrispStrobe/crispwright/pull/2814). Ten wired routes and ten disconnected-DOUT cases passed. [Simulator results](https://github.com/CrispStrobe/crispwright/blob/213e687f7d85339068666c1716f71cb861ceb687/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#two-max7219-matrices-on-uno-and-nano)
- [x] Publish [editable two-panel MAX7219 sources](docs/avr-spi-device-cards.md#two-max7219-matrices) and the [device API](docs/circuit-api/max7219.md) in all five languages. Reproduce all five AVR images byte-for-byte, verify the ten wired Uno/Nano selections with DOUT connected and open, and run all 40 editable Code combinations on the supported portable GPIO boards.
- [x] Test the main-based [CrispWright integration](https://github.com/CrispStrobe/crispwright/pull/2833) with the new engine pin. All ten Uno/Nano combinations passed with DOUT connected and open. The installed browser build rendered both panels for all ten native choices and drove both panels from all five editable Nano programs through **Run in Circuit**.
- [x] Land the [MAX7219 cascade timing fix](https://github.com/CrispStrobe/cw-board/pull/892). Both 386 floppy-export tests now include the blank-floppy source hash. The exact engine revision passed all five jobs in [upstream run 50032319703](https://github.com/CrispStrobe/cw-board/actions/runs/50032319703).
- [x] Merge the [combined CrispWright gallery change](https://github.com/CrispStrobe/crispwright/pull/2833) into main after the [required source check](https://github.com/CrispStrobe/crispwright/actions/runs/50038673874) passed. The installed app rendered both panels for all 20 Uno, Nano, Pico, and Pico 2 language choices. The wired CLI replay passed all 20 connected cases and all 20 cases with DOUT disconnected.
- [x] Qualify [native two-panel MAX7219 firmware on Pico and Pico 2](docs/pico-spi-device-cards.md#two-max7219-matrices). Build all five languages twice for each board and verify the wired circuits with DOUT connected and open. Record the pin map, level shifting, and firmware memory use.
- [x] Qualify native two-panel MAX7219 firmware on [micro:bit V2](docs/microbit-v2-spi-device-cards.md#two-max7219-matrices), [STM32F030 and STM32G030](docs/stm32-spi-device-cards.md#two-max7219-matrices). Fifteen images reproduced byte-for-byte. The wired simulator checked each with both panels connected and with DOUT open. The board guides record the pin maps, 3.3 V level shifting, and flash and static RAM use.
- [ ] Land the [micro:bit V2 and STM32 gallery extension](https://github.com/CrispStrobe/crispwright/pull/2836). The draft includes the 15 native choices and 30 wired replay cases. Done means each installed choice loads the matching image and schematic, renders both panels, and passes the required CrispWright source gate.
- [ ] Qualify native two-panel MAX7219 on STC89C52RC, Z80 CP/M, and W65C22. Extend the [STC89 SPI provider](c/ports/stc89/spi-circuit.h) to accept the four-byte write. Verify that the Z80 and W65C22 providers keep LOAD low for all 32 clocks. The Done condition is five wired language replays per supported port with independent near and far pixels, the disconnected-DOUT fault, and a memory budget for each image.
- [x] For all five consumers, measure button readback, LED current, L293D forward and reverse, coast and brake, enable ordering, and enable falling when simulated power is removed.
- [ ] The installed Circuit gallery offers the qualified language choices and runs the same images. Update the device pages with the native coverage and any remaining compiler or provider gaps. Keep I²C and SPI as follow-up work after GPIO and timing pass.

These tasks use wired simulation for acceptance. Add physical-board
claims only when the named hardware and matching circuit have their own
measurement record.

### Inventory and scope

Surveyed 2026-12-06 against CrispWright `910290648`, its installed Circuits Editor pin `bw-circuit-ui 72173f3` and engine pin `bw-board b63701e5`. The current engine head `e3ecbb82` is 48 commits ahead of the installed pin. The standalone editor currently tests against `bw-board da447ee8`; use both package combinations when changing a shared contract.

The editor's [sidebar](https://github.com/CrispStrobe/cw-circuit-ui/blob/72173f3/src/components/PartPalette.jsx) has 191 entries, representing 154 distinct literal kinds across 18 categories. The installed engine pin returns 304 registered kinds and 31 additional built-ins. The two counts describe different surfaces. The sidebar counts include variants and placement aids. The registry includes internal device stages and devices reachable through a saved example, import or direct netlist. Some palette entries resolve through aliases, solver stamps, board connectors or wiring-only parts outside that raw engine union. `bw-parts` supplies art and terminal geometry. Check electrical reachability, behavior, visible readout and language execution for the specific part variant before saying it is supported. [Palette and engine coverage](https://github.com/CrispStrobe/cw-circuit-ui/blob/72173f3/test/palette-engine-coverage.test.js) · [Device behavior census](https://github.com/CrispStrobe/cw-board/blob/b63701e5/DEVICE-CENSUS.md)

| Part family | Observed editor or engine coverage | CrispLib opportunity and dependency |
| --- | --- | --- |
| Switches and simple outputs | Sidebar button, switch, DIP, keypad, LED, RGB LED, buzzer and speaker. Engine also models digital sensors such as reed, Hall, touch, PIR and tilt. | Shared GPIO read/write and debounce, then matrix scan and quadrature. LED and relay loads reuse GPIO. Tones and RGB dimming need a timed output backend. |
| Analog sensors | Sidebar TMP36, thermistor, LDR, thermocouple and soil/gas inputs. Engine also models analog light, force/flex, Hall and accelerometer parts, multiplexers and MCP3008. | Portable integer conversions for TMP36 and dividers, with ADC reference and units explicit. Use a named ADC backend or MCP3008 over SPI. Raw/relative readings are sufficient for uncalibrated stimuli. |
| Pulse and single-wire sensors | Sidebar triggered ultrasonic and DHT22. Engine includes DHT11, DS18B20 and other pulse-output variants. | Ultrasonic trigger/echo and timed input first. Separate DHT pulse decoding and Dallas 1-Wire reset, presence, ROM and CRC contracts. Qualify timeouts and checksum against the exact device. |
| I²C sensors and converters | Engine models BMP280, TCS34725, BH1750, INA219, VL53L0X, MPU6050, SGP30, VEML7700 and AS5600. MCP4725 is in the sidebar. Many sensor kinds are engine or example candidates without direct sidebar entries. | After I²C, start with a small register-based sensor or DAC. Then BMP280 compensation, INA219 calibration, color and motion. Defer VL53L0X initialization/address changes and SGP30 timing until their model subsets and primary references are verified. |
| Actuators and motor control | Sidebar relay, L293D, servo, DC/gearmotor, vibration motor and encoder motor. Engine has H-bridge behavior and additional stepper/solenoid models. | Servo pulse output, H-bridge direction/enable/PWM, quadrature and stepper sequencing. Distinguish voltage-driven loads from firmware-facing control pins. Test stop, enable polarity and missed encoder edges. |
| Displays and LED drivers | Sidebar parallel and I²C character LCD, clock display, SSD1306, MAX7219, NeoPixel, raw LED matrices, bargraph and seven-segment variants. Engine also has ST7920, SPI/parallel ILI9341 variants and retro video devices. | 74HC595 and segment encoding, then HD44780/PCF8574, MAX7219 and SSD1306 with bounded buffers. TM1637 uses its own two-wire protocol. WS2812 needs a qualified waveform backend. ILI9341/ST7920 follow with bounded streaming. TMS9918 and other retro video use target-specific ports. |
| Time, storage and expansion | Sidebar PCF8574, generic EEPROM, AT24C64 and shift register. Engine adds DS3231, DS1302 and AT24C02. Processor buses model VIA/PPI, UARTs and memory devices. | PCF8574 first, then DS3231 and exact AT24C variants. Share BCD/calendar only from a qualified provider. Keep DS1302's three-wire transport, EEPROM page geometry and processor address maps explicit. |
| Communication and audio modules | Sidebar IR transmitter/receiver, remote and PS/2. Engine adds UART-backed HC-05 and DFPlayer, nRF24, RF433, PS/2 mouse and sound parts. | UART frame and byte-stream helpers, then small command codecs where model behavior is observable. IR and PS/2 require timed capture/drive. RF433 needs a named modulation/frame profile. Qualify radio and audio claims against what each model exposes. |
| Circuit infrastructure | Rails, breadboards, passives, bare transistors, op-amps, gates, optics, RF components, instruments and wiring-only parts. | Cover these with circuit fixtures, diagnostics and example circuits. Digital logic gets a driver when firmware actually speaks to it, such as a shift register or a keypad encoder. |

### nRF24L01+ Circuit qualification

- [x] Add the C driver and five named Circuit bindings. Run the existing
  packet fixture under strict C89.
- [x] Qualify the five bindings on a two-radio Circuit bench across all eight
  hosted MCU profiles. Publish the editable example and schematic in Circuit
  and Code. Verify delivery, retry failure on a channel mismatch, receive FIFO
  consumption, and pin release.
- [x] Limit the hosted byte-oriented API to one- and two-byte static wire
  widths. At width two the second byte is zero padding. Keep full packets in
  the native C driver.
- [ ] Add caller-owned packet buffers and qualified native MCU adapters.
  Require a wired replay for each added route and document its supported widths.

### Five-library completion gate

Complete the work in this order. A checked cell requires the authored program
to run on a saved, wired Circuit through its real runtime. Pure host-vector
tests and console replays are useful during development. For completion, each
library also needs negative-case coverage, measured pin or device behavior,
cleanup on Stop, and a disconnected Chromium replay of the installed route.
Use `b63701e5` as the engine comparison baseline and freeze the adopted
engine, compiler and provider revisions in the execution record.

| Library | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal | Electrical acceptance |
| --- | --- | --- | --- | --- | --- | --- |
| Button and GPIO | Pass | Pass | Pass | Pass | Pass | Contact bounce and released/pressed reads, debounce vectors, measured LED current and invalid pin |
| LED/GPIO PWM | Pass | Pass | Pass | Pass | Pass | Period/high time, steady 0% and 100%, invalid values and Stop |
| L293D motor channel | Pass | Pass | Pass | Pass | Pass | Signed shaft motion, coast, brake, disable-before-direction and release |
| PCF8574 expander | Pass | Pass | Pass | Pass | Pass | Address straps, released input and driven output, NACK and stuck bus |
| HD44780 character LCD | Pass | Pass | Pass | Pass | Pass | Initialization from reset, addressed text, error propagation and repeat initialization |

The 6 December 2026 receipt covers CrispWright's wired Uno host route.
The four compiled consumers use the ACK EM44 Circuit host with the scoped
`/dev/bw-circuit` transport. CrispBASIC uses the restricted BBC BASIC
WASM interpreter with simulation ABI 3. All 25 cells and 16 additional
Chromium checks passed. The simulator used the existing bw-board
`b63701e5` and bw-circuit-ui `72173f3` pins. Native C89 GPIO and I²C
vectors also passed. [Circuit ABI](docs/circuit-peripherals.md)

### Second five-library batch

| Library | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal | Electrical acceptance |
| --- | --- | --- | --- | --- | --- | --- |
| DS3231 | Pass | Pass | Pass | Pass | Pass | Repeated START, seven-byte snapshot, leap-day rollover, oscillator-stop flag and negative temperature |
| MCP4725 | Pass | Pass | Pass | Pass | Pass | A0-selected address, 12-bit register round trip, measured analog output and NACK |
| AT24C02 | Pass | Pass | Pass | Pass | Pass | Random reads, byte writes on adjacent pages and at address 255, write-protect strap and NACK |
| MAX7219 | Pass | Pass | Pass | Pass | Pass | Mode 0 register latching, all eight rows, scan limit, intensity and display-test state |
| MCP3008 | Pass | Pass | Pass | Pass | Pass | Three-byte mode 0 frame, measured divider voltages, full-scale and differential codes |

All 25 combinations passed. The full Chromium replay across both batches
passed 76 checks, including cancellation during combined I²C and SPI for
all five consumers. CrispBASIC uses simulation ABI 4. The engine includes
the MCP3008 timing fix at bw-board `a334bedb`. Native C89 vectors passed
for the exact RTC, DAC, EEPROM and SPI frames.
[Bindings and transport limits](docs/circuit-peripherals.md)

### Third five-library batch

| Library | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal | Electrical acceptance |
| --- | --- | --- | --- | --- | --- | --- |
| BH1750 | Pass | Pass | Pass | Pass | Pass | ADDR high, cycle settle delay, 40,000 lx decoded from the two-byte measurement, NACK |
| AS5600 | Pass | Pass | Pass | Pass | Pass | 270° raw and filtered readings, magnet status, AGC and magnitude, repeated START |
| SSD1306 | Pass | Pass | Pass | Pass | Pass | Initialization, page-addressed pixel bytes, last address in page 7 and invalid bounds |
| BMP280 | Pass | Pass | Pass | Pass | Pass | SDO high, chip ID, trim reads, −12.50 °C and 98,760 Pa, cache invalidation on NACK |
| RC servo | Pass | Pass | Pass | Pass | Pass | 1 ms and 2 ms high pulses in 20 ms frames, measured shaft movement and Stop |

The offline replay exercises 75 device/language cells, 45 Stop cases,
five missing-pull-up cases and one ACK instruction limit. The earlier 76
cases are included. Each has an editable Code Examples variant. The
five L293D guide programs also run in the same wired Circuit.
[API examples](docs/circuit-api-examples.md)

### Shift registers, keypad, display, and analog temperature

[Device APIs, wiring, and replay](docs/gpio-peripheral-batch.md)

**Hosted definition of done**

- [x] Deliver five parts with named calls and a device page per part. Each page covers arguments, units, errors, wiring, and programs in all five languages.
- [x] Offer editable Circuit and Code cards with the same wiring, five language choices, schematic previews, and a board picker limited to qualified pin maps.
- [x] In offline Chromium, assert 74HC595 byte latching and measured LED current, 74HC165 bit order, all hexadecimal segment patterns, a live keypad press and release, and TMP36 conversions above and below zero.
- [x] Replay the complete device-page programs on Uno R3 and the wired examples on each offered board.

**Native adapter definition of done**

- [x] Publish the five Uno and classic Nano firmware examples and verify them on both wired ATmega328P profiles. [Build and replay](docs/atmega328p-gpio-peripherals.md)
- [x] Publish the five Pico UF2 examples and qualify 3.3 V wiring, input changes, and disconnection faults. [Build and replay](docs/pico-gpio-peripherals.md)
- [x] Publish the shift/ADC and keypad fixtures on STM32F030 and STM32G030, each with all five native programs. Verify shared-clock isolation, live temperature and key changes, idle keypad rows, and wiring faults. [Build and replay](docs/stm32-gpio-peripherals.md)
- [x] Qualify nonconsecutive micro:bit V2 keypad pins, high-impedance rows, and column pull-ups. Publish the separate shift register, digit, and TMP36/ADC fixture and the five native programs for each bench. [Build and replay](docs/microbit-v2-gpio-peripherals.md)
- [x] Publish the shift-register, digit, TMP36/ADC, and keypad firmware for STC89 and Z80/CP/M in all five languages. Replay normal operation, live input changes, and faults. STC89 releases each row through its quasi-bidirectional port. Z80 uses four low-side switches and column pull-ups. [STC89 build and replay](docs/stc89-gpio-peripherals.md) · [Z80 build and replay](docs/z80-gpio-peripherals.md)
- [x] Export edited CrispBASIC for the STC89 and Z80/CP/M fixtures from Code. Build the ZIP with the board toolchain, load its result onto the original bench, and replay the compiled changes. Check the STC89 flash limit and the Z80 RAM and port map before attaching the image.
- [x] Deliver the two 65C02/W65C22 fixtures in all five languages and package editable CrispBASIC exports. Verify segment current, shared SPI and shift clock, keypad row release, and bad wiring on the wired simulator. [W65C22 build and replay](docs/w65c22-gpio-peripherals.md)
- [ ] For each native platform, publish the wired fixture and five language programs. Verify shift edges, segment current, keypad release, ADC reference, and failure handling on the instruction-level simulator. Record unsupported combinations on the device pages with the condition that prevents them.

### STC89 native I²C peripherals

- [x] Deliver five dedicated 8 KiB fixtures for PCF8574, HD44780 16×2, DS3231, MCP4725 and AT24C02. Build and replay the five languages on every fixture.
- [x] Decode the I²C frames, verify clock timing, test held SCL and SDA, and check the display, DAC voltage, clock state, expander LED, and EEPROM contents.
- [x] Export and reload edited CrispBASIC for all five fixtures. Record the on-chip flash boundary, wiring, source and replay steps in the [STC89 I²C guide](docs/stc89-i2c-peripherals.md).

### STC89 native I²C sensor snapshots

- [x] Deliver native TCS34725, INA219, MPU6050, VEML7700, and SGP30 Circuit examples with schematic previews and firmware in all five languages.
- [x] Replay 25 firmware images across 100 wired cases. Check measurements, address NACK, the documented ID, readiness and CRC failures, and the VEML7700 clock range.
- [x] Export, edit, rebuild, and reimport one CrispBASIC project per sensor. Link the named device API, wiring, sources, and replay commands from the [STC89 sensor guide](docs/stc89-sensor-snapshots.md).
- [ ] Qualify the bus, voltage translation and sensor responses on a physical STC89 board.

### STC89 native SPI and I²C peripherals

- [x] Deliver five device fixtures for MAX7219, MCP3008, BH1750, AS5600, and SSD1306 with native firmware in all five languages and schematic previews.
- [x] Check SPI frames, display output, both ADC modes, I²C measurements, address NACK, held clock and data, and the MCP3008 conversion deadline in the wired simulator.
- [x] Build edited CrispBASIC ZIPs, import their images, and verify the same wired fixtures. Link the named APIs, source, pin maps, and replay commands in the [STC89 SPI and I²C guide](docs/stc89-spi-peripherals.md).
- [ ] Qualify the five circuits on physical hardware.

### STC89 combined I²C and SPI workbenches

- [x] Add STC89C52RC as a selectable chip on all three shared cards.
  Link the language sources, per-device APIs, wiring, and offline build
  commands in the [workbench guide](docs/stc89-i2c-workbenches.md).
- [x] Fit all 15 language images in 8 KiB. Preserve Standard-mode I²C,
  the 3.3 V and 1.8 V branches, independent SPI chip selects and the
  ADC conversion deadline. Record the simulator and compiler versions,
  image sizes, fault replays, and editable CrispBASIC round trips in
  the [qualification report](reports/stc89-i2c-workbench-qualification.md).

### Application-facing peripheral APIs

All device references live under [Circuit peripheral API](docs/circuit-api/README.md).
The named bindings cover GPIO, PWM, the L293D and servo, I²C and SPI
peripherals, and native framebuffer operations. The board provider still
owns the transport and pin capabilities. The low-level Circuit ABI remains
available for existing ROMs and board ports. The hosted CrispBASIC runner
includes named libraries on request. The compact CrispBASIC compiler
links the same call names against a board provider using the generated
signature manifest. The named native examples include L293D motor control,
HD44780 20×4 text, SH1106 and SSD1306 framebuffer text, and TCS34725
measurements. Extend wired coverage across the remaining provider and
device combinations before advertising their native support.

### Circuit peripheral feature completion

The completion target for each device is the smallest named API that covers its
common applications across ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol, and
ACK Pascal. Preserve the existing raw calls and their error codes. Use readable
physical units, names for modes and channels, and a short setup step where it
saves repeating wiring details. Reuse an existing named or native implementation
when it can meet the same contract.

- [ ] **Portable value and instance conventions.** Decide how the five
  languages receive signed values, full-range unsigned 16-bit readings, and
  wider measurements. Keep one coherent sample per acquisition, with explicit
  lifetime and error semantics. Done when boundary tests cover negative physical
  values, 32767/32768/65535, invalidated samples, and two devices on a shared bus.
  Use wider arithmetic internally or define a split-value result only where the
  full range cannot fit. Keep sampling and conversion usable on 16-bit targets
  without requiring floating point or allocation.
- [ ] **Analog and optical readings.** Deliver the named application values in
  the first table. Done when scale, rounding, saturation or overflow, and source
  sample are specified and tested. The DAC, ADC and TMP36 demos expose voltage
  at the simulated circuit. The optical demos show counts or lux with the
  configured range stated. Include an absent-device or failed-conversion case
  for each affected driver.
- [ ] **Motion, environmental and timing APIs.** Deliver the second table.
  Done when range and unit tests cover both signs, saturation, configured
  settings, timing and stop behavior. Verify both telemetry and visible
  actuation where the simulator models them. Advertise sustained timing only
  on providers that can implement it. Keep the existing finite-pulse calls
  available for other providers.
- [ ] **Displays, digital expansion, clock and storage.** Deliver the third
  table. Done when gallery examples visibly change pixels, glyphs, outputs or
  keys, and clock and storage examples demonstrate the corresponding state
  changes. Test read/modify/write state, boundary coordinates, and invalid input
  where applicable. Use the existing small-memory or direct-write display paths
  where a full framebuffer is impractical.

#### Analog and optical readings

- [x] Add DAC and ADC millivolts, signed TMP36 temperature, lossless BH1750
  decimal parts, and INA219 voltage, current and power. Preserve the raw
  calls. Verify all five named language surfaces through the wired hosted
  Uno fixture. Verify the five programs compiled from CrispBASIC on the
  native STC89 simulator.
- [ ] Qualify the other advertised native firmware consumers and routes for
  these new calls. Keep the existing raw-program qualification separate.


| Device | Completion target |
| --- | --- |
| MCP4725 | Raw write and read are in place. Add a portable convenience for output in millivolts using explicit reference millivolts. Test rounding and range, and teach both a held output and a short stepped waveform. EEPROM persistence can wait for a startup-output use case. |
| MCP3008 | Keep single-ended and differential codes. Add voltage conversion using the actual reference and document the channel/pair mapping and endpoint behavior. Teach moving an analog input and checking the code and voltage. |
| TMP36 | Add a named temperature result in tenths of a degree Celsius. Accept a measured millivolt value so built-in ADCs can reuse the conversion, and retain the MCP3008 reading path. Test below, at, and above zero. |
| BH1750 | Offer a direct whole-lux result covering the full unsigned range. Keep continuous high-resolution as the default. Add alternate modes only with a documented measurement-time or range requirement. |
| VEML7700 | Return lux from ambient data using a known gain and integration time. Keep white-channel counts and expose gain and integration controls only where both the driver and simulator can verify them. |
| TCS34725 | Return coherent RGBC channels without manual byte assembly and expose gain and integration. Include a repeatable color-comparison example. Derived lux and color temperature need a defined calibration model before inclusion. |
| INA219 | Return signed shunt voltage and bus voltage in named units. Add current and power with explicit shunt resistance and overflow checks. Preserve raw register access and qualify reversed current and bus status bits. |

- [x] Add physical-unit and full-width results for AS5600, BMP280, MPU6050,
  VEML7700 and TCS34725. Use software zero, fixed-point units and a typed sample
  under the existing default configuration. Exercise all five languages on
  wired Uno and Pico fixtures, and the five CrispBASIC programs as native
  STC89 firmware in the simulator.
- [ ] Qualify adjustable motion ranges and optical gain and integration
  against fixtures that model those settings. Extend native replay for the
  remaining board and language routes.

#### Motion, environmental and timing APIs

| Device | Completion target |
| --- | --- |
| AS5600 | Add a named angular result and magnet-presence/strength checks. Teach mechanical zero in software and verify rollover across a full turn. Leave irreversible sensor programming outside the portable API. |
| MPU6050 | Return coherent acceleration, angular rate and temperature in documented fixed-point units. Keep selectable ranges coupled to scaling, and qualify stationary and moving fixtures. Motion interrupts and DMP integration can wait for applications that need them. |
| BMP280 | Keep the compensated snapshot. Make temperature and pressure units clear and easy to consume, with useful sampling presets when verified. Pressure-to-altitude is a separate calculation that requires a sea-level reference. |
| SGP30 | Expose full-width raw readings as the base feature. Add a distinct air-quality mode when the model can reproduce initialization, one-second sampling, warm-up, and baseline behavior. Preserve raw signals as raw readings. |
| LED PWM | Keep the finite pulse API. Add persistent duty and explicit stop on providers that can schedule it while the program runs. Verify 0%, 25% and 100% behavior and release on program stop. |
| L293D | Keep named direction, coast and brake. Add bounded speed and change direction through a disabled state. Verify both sustained speed where provided and safe stop, power-down and reversal. |
| RC servo | Keep finite frames. Support microsecond pulse widths and a convenience position mapping with explicit endpoint calibration on capable providers. Qualify center, endpoints, hold and release. |

#### Displays, digital expansion, clock and storage

- [x] Add debounced button polling and events, latch-preserving PCF8574
  output updates, per-bit 74HC595 output and 74HC165 input helpers, and
  keypad key states, events, and character lookup. Put the API and executable
  five-language quick starts on each device page. Verify the gallery calls
  on wired Uno and Pico and compile and replay CrispBASIC for all five
  devices in the native STC89 simulator.
- [ ] Extend qualification of these new calls to every supported native
  board and consumer. Use wired fixtures to exercise arbitrary keypad pin
  lists, keypad ambiguity followed by a released state, multi-chip shift
  order, and the PCF8574 interrupt wherever the provider supports it.

- [x] Add decimal-point and blank control for the 74HC595-driven digit,
  matrix fill, clear and row-mask drawing, whole-string text and backlight
  for both HD44780 sizes, and shared OLED pixel, clipped text and show for
  SSD1306 and SH1106. Verify all five language examples on wired Uno and
  Pico and compile and replay CrispBASIC for each display library on
  STM32F030 and STM32G030. Link the named calls from the README.
- [ ] Qualify the remaining display firmware and consumer combinations
  with the new calls. Keep the STC89 page-streamed OLED path documented
  beside the shared buffered API. Verify the two matrix panel positions
  and LCD DDRAM boundaries in the wider matrix.


- [x] Add a whole-date/time setter for DS3231 on the native STM32F030 and
  STM32G030 fixtures. Reject invalid dates before bus traffic, calculate the
  weekday, and set all seven registers in one transfer. Build and replay the
  five language programs on both profiles.
- [x] Add bounded AT24C02C block reads and page-aware writes to the native C
  driver. Define the completed byte count and preserve the unread suffix on a
  failed read. Verify page crossings, the final byte, a protected chip, missing
  addresses, and write-completion polling.
- [x] Add a bounded hosted I²C frame transport for up to nine outgoing
  bytes and fifteen incoming bytes, including write-address probes.
  Keep incomplete frames local to the run. Verify that only commit
  touches the bus, and qualify the DS3231 calendar in the five hosted
  languages across all eight editable controller profiles.
- [x] Add hosted EEPROM block calls to all five Circuit languages. Define
  run-local buffer ownership and report completed bytes on failure. The
  Circuit and Code example spans three page writes and checks readback,
  missing addresses, and retention after a simulator power cycle on eight
  controller profiles. The native C fixture tests delayed write acknowledgment.
- [x] Qualify named EEPROM block calls through all five native language
  routes on STM32F030 and STM32G030. Replay the installed images and rebuild
  the two CrispBASIC firmware exports.
- [ ] Bring these calendar and EEPROM calls to more native providers,
  then qualify them with their own wire and firmware fixtures.


| Device | Completion target |
| --- | --- |
| GPIO and buttons | Preserve named GPIO. Offer pressed, released and change events from a pollable debouncer with caller-owned state, explicit polarity, and timing. Test bounce, long hold, and two independent buttons. |
| PCF8574 | Preserve entire-port access. Add masked and per-pin helpers that preserve the output latch and release inputs on write. Verify that an externally pulled-low input cannot corrupt an unrelated output update. |
| 74HC595 | Keep byte writes. Add a pin-update helper using a known output shadow. Qualify latch timing and output order. Add a chained write when a working multi-chip circuit can prove it. |
| 74HC165 | Keep one coherent byte capture. Add named bit access and a button-scan recipe. Add multiple-register capture when a working multi-chip fixture can prove load, order and clocking. |
| 4×4 keypad | Qualify arbitrary row and column wiring across supported providers, label keys with an application-supplied map, and offer debounced press/release events. Retain the multiple-key result for boards without reliable anti-ghosting. |
| Seven-segment | The current fixture is a single 74HC595-driven digit. Complete the digit, decimal point and blank API for that wiring. Treat multiplexed multi-digit displays as a separate fixture with a measured refresh contract. |
| HD44780 | Make cursor, clear, text and backlight consistent for the two supported sizes and backpack. Prove wrap/clipping behavior and keep begin/configuration explicit. Character definitions and display shifts are optional extensions. |
| MAX7219 | Build pixel, clear and drawing helpers on the existing row and paired-matrix support. Qualify pixel orientation, both panel positions, brightness and a visible scrolling example. General chains can follow a requirement beyond two panels. |
| SSD1306 | Provide a common clear/text/pixel/show entry point wherever native buffering is qualified. Retain and document direct page writes for low-memory routes and verify bounds for both. |
| SH1106 | Match the high-level drawing contract with SSD1306 while retaining controller-specific addressing and offset. Verify right-edge clipping and visible column alignment. |
| DS3231 | Add whole-date/time read and set application calls and expose oscillator status and temperature. Verify midnight, leap day, range errors, and validity. Add alarms and square-wave output when the simulator and example exercise the interrupt pin. |
| AT24C02 | Add bounded sequential block read and write with page-safe writes and completion polling. Verify data beyond page boundaries, across restarts, and at the end of memory. Specify progress on a partial failure. |

A slice is complete when its named calls, argument units, return values, setup
and examples are documented on the device page. All five language programs
must load from CrispWright, pass the wired simulator on the advertised routes,
and demonstrate the result on the display, scope, widget, or console. Run
provider contract tests for supported transports and record actual simulator
coverage per board and language. Distinguish hosted simulation, native firmware
simulation and physical verification. Test error and cleanup paths as well as a
successful lesson. Use a datasheet for device behavior and retain compatible
source licenses when code is reused.

### Make examples readable before running them

- [x] Generate quick starts with named CrispBASIC arguments and explain
  positional arguments in CrispLogo, Cowgol, and ACK Pascal. Keep the
  quick start before the board compatibility table.
- [x] Explain how each peripheral works and what to wire, run, and observe
  on its device page. Record units and ranges next to the named API.
- [x] Audit the 1,274 native Circuit programs and 186 generated gallery
  programs for literal arguments, missing units, and expected results.
  Use the scan to prioritize review; it cannot judge a comment's accuracy.
  Clarify the DAC and representative bus, ADC, and sensor fixtures first.
- [ ] Review each Circuit lesson in the editable gallery and its native
  source. Done when the first use of a pin, address, unit, bit mask, or
  device setting makes its purpose clear, the program says what to
  observe and where, and the simplest runnable path uses the named API.
  Keep fault injection in the qualification examples or explain the
  expected error where it is part of the lesson. Replay changed source on
  its supported simulator routes and check the visible output.

### Choose a chip on each Circuit lesson

- [x] Group native firmware and editable variants by lesson. The Chip and Language choices select the corresponding board and program, using the existing qualified wiring and firmware.
- [x] Check every native catalog entry and board/language pair, including the shared AVR image on both Uno and Nano and the separate G-Pascal configuration for 65C02 variants.
- [x] Check the picker in Chromium on native and editable routes. Keep portable source accessible in Code → Examples.
- [ ] Verify the grouped cards on the published CrispWright site after the next combined release.

### Extend native display, BMP280, and servo coverage

- [x] Add HD44780 20×4, buffered SSD1306 and SH1106, BMP280, and RC servo to Uno R3, classic Nano, and micro:bit V2. Serve the five languages from the same device cards.
- [x] Add BMP280 to both STM32 profiles and the two buffered OLED examples to Pico. Publish the exact [board and API matrix](docs/native-display-sensor-servo.md).
- [x] Check firmware output on each wired simulator, including complete display output, calibrated readings, PWM timing, and injected faults.
- [x] Add standalone Pico BMP280 and servo firmware and standalone STM32F030/G030 servo firmware to their shared device cards. Check all 20 new board, device, and language choices, their wired behavior, and the four editable CrispBASIC exports.
- [x] Add standalone HD44780 20×4 firmware, all five language choices and matching schematics to the Z80/CP/M and 65C02 device-card routes. Verify all four rows, address NACK, held SCL and SDA, and both editable CrispBASIC exports.
- [x] Add full-buffer SSD1306 and SH1106 text to the Z80 and 65C02 cards in all five languages. Check the stack margin, all eight panel pages, display clipping, bus faults, and four editable CrispBASIC exports. Link the named drawing APIs and board wiring from the device references.
- [x] Add HD44780 20×4, SSD1306 text, and SH1106 text as STC89 choices in the shared device cards. Fit each of the five consumers into the 8 KiB flash and on-chip RAM. Verify the four LCD rows, both OLED images and their clipping, I²C faults, schematics, and three editable CrispBASIC exports. [STC89 display APIs and builds](docs/native-display-sensor-servo.md#hd44780-ssd1306-and-sh1106-on-stc89c52rc)
- [x] Add BMP280 snapshots to the STC89 card. Use the existing level-shifted I²C bus and qualify the fixed-width compensation against the host vectors. Done when all five toolchains fit the board and pass pressure, temperature, wrong chip ID, NACK, and held-line replays, and the edited CrispBASIC build replays on the same fixture.
- [x] Add the STC89 RC servo adapter. Pick a timer that can coexist with the ACK UART and qualify pulse width, frame period, stop, and disconnected signal behavior. Done when the shared card offers five tested language routes and the API page records the wiring and timing.
- [x] Add Pico 2 (RP2350) startup, pad mapping, I²C, and servo timing to the native simulator. Qualify Pico 2 on the five shared display, BMP280, and servo cards in CrispBASIC, CrispLogo, and Cowgol. [Pico 2 wiring and builds](docs/native-display-sensor-servo.md#pico-2-rp2350)
- [x] Build RP2350 ARM firmware for ACK EM BASIC and ACK Pascal. Verify both languages across the five Pico 2 device cards, including the wired fault cases. [Rebuild and replay](docs/native-display-sensor-servo.md#pico-2-rp2350)
- [x] Add the Pico 2 Code Editor ZIP profile. Edit each of the five CrispBASIC examples, build its RP2350 ELF and UF2 from the ZIP, and replay the imported result against the saved Circuit wiring.
- [x] Add the level-shifted 5 V I²C fixture, mixed SPI/I²C fixture, and five I²C sensor snapshots to the Pico 2 chooser. Verify open-drain retries, SPI signal timing, full outputs, fault responses, and edited CrispBASIC ZIPs across those devices.
- [x] Add individual PCF8574, HD44780 16×2, DS3231, MCP4725, and AT24C02 cards for Pico and Pico 2. Qualify 50 firmware routes using named APIs, ten edited CrispBASIC exports, and the same wired fixtures for cold boots, held lines, and disconnected devices. [Pico device cards and replay](docs/pico-i2c-device-cards.md)
- [x] Add individual TCS34725, INA219, MPU6050, VEML7700, and SGP30 cards for Pico and Pico 2. Require 50 firmware routes, 200 wired runs including sensor fault cases, and ten edited CrispBASIC ZIP exports. [Pico sensor cards and replay](docs/pico-i2c-sensor-cards.md)
- [x] Add individual MAX7219, MCP3008, BH1750, AS5600, and SSD1306 page-mode cards for Pico and Pico 2. Require 50 firmware routes, 210 wired cases for output, timing, and bus faults, and ten edited CrispBASIC ZIPs. [Pico SPI and I²C device cards](docs/pico-spi-device-cards.md)
- [x] Add individual 74HC595, 74HC165, seven-segment digit, TMP36, and 4×4 keypad cards for Pico and Pico 2. Require 50 firmware routes, 150 wired simulator cases, and ten edited CrispBASIC ZIPs. Check displayed segment current, latched LEDs, input bit order, live analog and keypad changes, and disconnected or incorrect inputs. [Pico GPIO device cards](docs/pico-gpio-device-cards.md)
- [x] Add individual PCF8574, HD44780 16×2, DS3231, MCP4725, and AT24C02 cards for Uno R3 and classic Nano. Require 25 shared HEX images, 50 board and language routes, 250 wired runs, and ten edited CrispBASIC ZIPs. [Uno and Nano I²C device cards](docs/avr-i2c-device-cards.md)
- [x] Add individual TCS34725, INA219, MPU6050, VEML7700, and SGP30 cards for Uno R3 and classic Nano. Require 25 shared HEX images, 50 board and language routes, 300 wired cases, and ten edited CrispBASIC ZIPs. [Uno and Nano I²C sensor cards](docs/avr-i2c-sensor-cards.md)
- [x] Add individual MAX7219, MCP3008, BH1750, AS5600, and SSD1306 page-mode cards for Uno R3 and classic Nano. Require 25 shared HEX images, 50 board and language routes, 210 wired cases, and ten edited CrispBASIC ZIPs. [Uno and Nano SPI and I²C cards](docs/avr-spi-device-cards.md)
- [x] Add individual PCF8574, HD44780 16×2, DS3231, MCP4725, and AT24C02 cards for STM32F030 and STM32G030. Require 50 firmware routes, 250 wired runs, and ten edited CrispBASIC ZIPs. [STM32 I²C device cards](docs/stm32-i2c-device-cards.md)
- [x] Add individual INA219, MPU6050, VEML7700, SGP30, and BH1750 cards for STM32F030 and STM32G030. Require 50 firmware routes, 280 wired cases, and ten edited CrispBASIC ZIPs. [STM32 I²C sensor cards](docs/stm32-i2c-sensor-cards.md)
- [x] Add standalone MAX7219, MCP3008, AS5600, and SSD1306 page-mode cards for STM32F030 and STM32G030. Replay them with the existing BH1750 card across 50 board and language routes, 210 wired simulator runs, and ten edited CrispBASIC ZIPs. [STM32 SPI and I²C device cards](docs/stm32-spi-device-cards.md)
- [x] Add individual PCF8574, HD44780 16×2, DS3231, MCP4725, and AT24C02 cards for micro:bit V2. Require 25 firmware routes, 125 wired runs, and five edited CrispBASIC ZIPs. [micro:bit V2 I²C device cards](docs/microbit-v2-i2c-device-cards.md)
- [x] Add individual TCS34725, INA219, MPU6050, VEML7700, and SGP30 cards for micro:bit V2. Require 25 firmware routes, 150 wired runs, and five edited CrispBASIC ZIPs. [micro:bit V2 I²C sensor cards](docs/microbit-v2-i2c-sensor-cards.md)
- [x] Add individual MAX7219, MCP3008, BH1750, AS5600, and SSD1306 page-mode cards for micro:bit V2. Require 25 firmware routes, 105 wired runs, and five edited CrispBASIC ZIPs. [micro:bit V2 SPI and I²C device cards](docs/microbit-v2-spi-device-cards.md)
- [x] Add standalone PCF8574, HD44780 16×2, DS3231, MCP4725, and AT24C02 cards for Z80/CP/M. Require 25 firmware routes, 125 runs against the wired port decoder and latch, and five edited CrispBASIC ZIPs. [Z80 I²C device cards](docs/z80-i2c-device-cards.md)
- [x] Add standalone TCS34725, INA219, MPU6050, VEML7700, and SGP30 cards for Z80/CP/M. Require 25 firmware routes, 150 wired runs, and five edited CrispBASIC ZIPs, including separate SGP30 CRC faults on the 1.8 V bus. [Z80 I²C sensor cards](docs/z80-i2c-sensor-cards.md)
- [x] Add standalone MAX7219, MCP3008, BH1750, AS5600, and SSD1306 page-mode cards for Z80/CP/M. Require 25 firmware routes, 105 wired runs, and five edited CrispBASIC ZIPs, including missing LOAD and MISO, address NACKs, and held I²C lines. [Z80 SPI and I²C device cards](docs/z80-spi-device-cards.md)
- [x] Add standalone PCF8574, HD44780 16×2, DS3231, MCP4725, and AT24C02 cards for 65C02/W65C22. Require 25 firmware routes across Eater and G-Pascal, 125 wired runs, and five edited CrispBASIC ZIPs. [65C02 I²C device cards](docs/w65c22-i2c-device-cards.md)
- [x] Add standalone TCS34725, INA219, MPU6050, VEML7700, and SGP30 cards for 65C02/W65C22. Require 25 firmware routes across Eater and G-Pascal, 150 wired runs, and five edited CrispBASIC ZIPs. [65C02 I²C sensor cards](docs/w65c22-i2c-sensor-cards.md)
- [x] Add standalone MAX7219, MCP3008, BH1750, AS5600, and SSD1306 page-mode cards for 65C02/W65C22. Require 25 firmware routes across Eater and G-Pascal, 105 wired runs, and five edited CrispBASIC ZIPs. [65C02 SPI and I²C device cards](docs/w65c22-spi-device-cards.md)
- [x] Add individual 74HC595, 74HC165, seven-segment digit, TMP36, and 4×4 keypad cards on Uno R3 and classic Nano. Verify 25 shared HEX images and 50 chip and language routes, 150 wired simulator cases, and ten edited CrispBASIC projects. [Uno and Nano GPIO devices](docs/avr-gpio-device-cards.md)
- [x] Add individual 74HC595, 74HC165, seven-segment digit, and TMP36 cards for STM32F030, STM32G030, and micro:bit V2. Verify 60 firmware routes, 165 wired runs, and 12 edited CrispBASIC projects. Keep the existing standalone keypad cards on all three boards. [STM32 and micro:bit GPIO devices](docs/stm32-microbit-gpio-device-cards.md)
- [x] Add individual 74HC595, 74HC165, seven-segment digit, and TMP36 cards for STC89, Z80/CP/M, and W65C22. Verify 55 new firmware images, rerun the five existing STC89 TMP36 images, check all 60 routes with 210 wired cases, and rebuild 12 edited CrispBASIC ZIPs. [Retro GPIO devices](docs/retro-gpio-device-cards.md)
- [x] Add standalone button input, digital LED, debounce, LED PWM, and PWM stop cards for Pico and Pico 2. Verify 50 firmware routes, 150 wired simulator cases, and ten edited CrispBASIC ZIPs. Check actual LED current, PWM period and duty, and the low output after the final pulse. [Pico basic GPIO cards](docs/pico-basic-gpio-cards.md)
- [x] Add standalone button input, digital LED, debounce, LED PWM, and PWM stop cards for STM32F030 and STM32G030. Verify 50 firmware routes, 150 wired simulator cases, and ten edited CrispBASIC ZIPs, including current drawn by the LED, PWM timing, and a low output after the final pulse. [STM32 basic GPIO cards](docs/stm32-basic-gpio-cards.md)
- [x] Add standalone button, LED, debounce, LED PWM, and PWM stop cards for Uno R3 and classic Nano. Verified 50 picker routes, 150 wired runs, and ten edited CrispBASIC projects. [Uno and Nano basic GPIO cards](docs/avr-basic-gpio-cards.md)
- [x] Add the same five cards for micro:bit V2 with the nRF52833 provider. Qualify 25 firmware routes, 75 wired simulator cases, and five edited CrispBASIC projects. Preserve the existing continuous button and LED lesson as its own card. [Micro:bit V2 basic GPIO cards](docs/microbit-basic-gpio-cards.md)
- [x] Add the five standalone GPIO and PWM cards for 65C02 with W65C22. Qualify 25 firmware routes across the Eater and G-Pascal maps, 75 wired runs, and five edited CrispBASIC projects. Measure LED current, Timer 1 ticks, PWM timing, and a low output after the final pulse. [65C02 basic GPIO cards](docs/w65c22-basic-gpio-cards.md)
- [x] Add the five standalone GPIO and PWM cards for Z80/CP/M. Qualify 25 firmware routes, 75 wired runs, and five edited CrispBASIC projects. Check the external pull-up, LED current, PWM timing, and the low output after the last pulse. Replay invalid settings and the 0% and 100% duty cases. [Z80 basic GPIO cards](docs/z80-basic-gpio-cards.md)
- [x] Add the five standalone GPIO and PWM cards for STC89C52RC. Qualify 25 firmware routes, 75 wired runs, and five edited CrispBASIC projects. Check button press and release, timing, inverter-driven LED current, and stable output after completion. [STC89 basic GPIO cards](docs/stc89-basic-gpio-cards.md)
- [ ] Confirm the cards on the combined hosted release and run a physical-board qualification.

#### Extend the continuous button and LED card

- [x] Generate continuous examples from the qualified debounce lessons
  for Uno, Nano, Pico, Pico 2, both STM32 profiles, 65C02, and Z80.
  Keep the existing micro:bit V2 and STC89 choices. Compile all five
  languages, exercise repeated button transitions and open wires, and
  verify LED current before and after powering the circuit off. Open
  all ten board choices in the gallery and rebuild edited CrispBASIC
  projects on the eight added boards.
  [Wiring, sources, and compiler requirement](docs/continuous-button-led.md)

#### Finish the standalone servo and pressure sensor board choices

**Scope.** Extend the shared **RC servo** and **BMP280** cards to Z80/CP/M
and 65C02 with W65C22. Keep one named API and a board-specific firmware
recipe for each card.

- [x] Add the RC servo on the W65C22 Timer 1 and Z80 latch fixtures.
  Run all five languages on both boards. Check pulse width, frame period,
  shaft movement, final low state, the open signal, and the W65C22 timer
  failure. Rebuild and replay an edited CrispBASIC project on each board.
  [Wiring, build commands, and sources](docs/retro-servo.md)
- [x] Add BMP280 to both retro fixtures. Verified ten Circuit choices,
  60 wired runs, and two edited CrispBASIC exports with the address
  strap changed to 0x76. The replays checked the 3.3 V sensor supply,
  chip ID, trim reads, subzero temperature, pressure, cache invalidation,
  address NACK, and bus release after held SCL and SDA.
  [Wiring, build commands, and sources](docs/retro-bmp280.md) ·
  [Device API coverage](docs/circuit-api/bmp280.md).


### Firmware adapters and physical qualification

CrispWright pins CrispBASIC `73240a9` with the micro:bit matrix and
pull-up button runtime. The native HEX rebuilds and wired replays use
that compiler pin.
[CrispWright compiler adoption](https://github.com/CrispStrobe/crispwright/pull/2816)

| Platform family | Firmware simulator evidence | Work remaining |
| --- | --- | --- |
| Pico/RP2040 and RP2350 | All five consumers qualify native GPIO, button debounce, LED PWM and L293D drive, coast and brake on RP2040. They exercise PCF8574, HD44780, DS3231, MCP4725, AT24C02, BH1750, AS5600, and SSD1306 over I²C, plus MAX7219 and MCP3008 over GPIO SPI. All five also use fixed-point BMP280 compensation and 20 ms servo frames. Pico 2 qualifies the same GPIO and motor behavior plus its mixed shift-register/keypad/TMP36 bench, HD44780 20×4, SSD1306, SH1106, BMP280, and RC servo in all five consumers. | Extend RP2350 coverage to more native device cards and verify the combined hosted release. |
| Z80/CP/M | All five languages use the named L293D operations through a 74HC374 at port `$40` on a 7.3728 MHz Z80. The `$40` output latch and `$41` input buffer also qualify the [mixed SPI/I²C devices](docs/z80-spi-sensors.md) and [five I²C sensors](docs/z80-sensor-snapshots.md) across all five languages. The CrispWright Circuit gallery source includes native `.COM` lessons for each bench. | Qualify additional peripherals on this port map. |
| AVR and Arduino | The wired Uno host matrix is complete. All five languages pass native L293D and the [mixed SPI and I²C fixture](docs/atmega328p-spi-sensors.md), [5 V I²C peripherals](docs/atmega328p-i2c-peripherals.md), and [3.3 V sensor snapshots](docs/atmega328p-sensor-snapshots.md) on Uno R3 and classic Nano. | Verify publication, qualify the general ACK compiler target, and add other AVR profiles where their pin maps and clocks are defined. |
| 6502 and 65C02 | All five consumers run native GPIO, a button, digital LED, LED PWM, and L293D motor control through a 1 MHz W65C22. CrispBASIC, CrispLogo, and Cowgol use Eater $6000. ACK EM BASIC and ACK Pascal use G-Pascal $7FF0. The five named L293D ROMs run from Circuit → Examples and release the bridge on Timer 1 faults. The VIA I²C ROMs exercise PCF8574, HD44780, DS3231, MCP4725, AT24C02, TCS34725, INA219, MPU6050, VEML7700, and SGP30. The VIA also qualifies MAX7219 and MCP3008 over SPI and BH1750, AS5600, and SSD1306 on the same board. Native transfers meet the VEML7700 clock-rate and MCP3008 conversion-time limits in the wired simulator. | Qualify additional memory maps and native timed sensor and actuator workloads. |
| STM32F030F4 | The Cortex-M0 port uses GPIOA and TIM14 to qualify MAX7219, MCP3008, BH1750, AS5600, and SSD1306 in native firmware from all five consumers. [SPI and I²C](docs/stm32f030-spi-sensors.md) It also qualifies digital GPIO, button debounce, LED PWM, L293D, and servo timing in all five consumers. [GPIO, motor and servo](docs/stm32f030-gpio-motor.md) | Qualify more sensors and physical boards. |
| STM32G030C6 | Both wired benches run native Cortex-M0+ firmware from all five consumers using the G030 GPIO map and 16 MHz reset clock. [STM32G030 guide](docs/stm32g030-circuit.md) | Qualify more sensors and physical boards. |
| STM32F030F4 and STM32G030C6 | All five native consumers drive HD44780 via PCF8574, read a separate PCF8574 GPIO expander, and use DS3231, MCP4725 and AT24C02 on a level-shifted I²C bus. [STM32 I²C guide](docs/stm32-i2c-peripherals.md) | Qualify additional I²C sensor types and physical boards. |
| STM32F030F4 and STM32G030C6 sensor snapshots | All five native consumers read TCS34725, INA219, MPU6050, VEML7700 and SGP30 on PA0/PA1. [STM32 sensor guide](docs/i2c-sensor-snapshots.md#native-stm32-sensor-firmware) | Extend coverage to physically connected sensor breakouts and additional addresses. |
| micro:bit V2 | All five consumers qualify native GPIO and L293D, five I²C sensors, five 5 V I²C peripherals through a level shifter, and the MAX7219, MCP3008, BH1750, AS5600, and SSD1306 mixed-bus fixture. [GPIO and motor](docs/microbit-v2-circuit.md) · [I²C sensors](docs/microbit-v2-sensor-snapshots.md) · [5 V peripherals](docs/microbit-v2-i2c-peripherals.md) · [Mixed SPI and I²C](docs/microbit-v2-spi-sensors.md) | Verify the three peripheral galleries on the published CrispWright site. |
| Other STM32, 8051/STC, ESP8266 and ESP32, nRF51/52, SAMD and newer MCU targets | Logical board profiles and CPU simulators are available on selected targets. | Build hardware bindings for each GPIO/timer implementation, and test transports through named CPU-backed circuits. |
| 8080, x86, 68k, and other retro or hosted profiles | Platform ports use their own I/O device, bus timing and runtime ABI. | Add a hardware map or a separately named host bridge per deployment. Qualify linked binaries and pin behavior. |

For a new firmware port, start with safe motor ordering and GPIO, then
add monotonic time and test cancellation or reset. Follow with I²C
combined transfers, SPI mode 0 and capture. Replay the five consumers per
supported board route, recording compiler, firmware image and engine pin.
Physical measurements require the named boards and matching wired parts.
The Circuit Editor chip picker also qualifies the host-driven pin maps for
classic Nano, Pico, micro:bit breakout, STM32F030, and STC89C52RC. The next
native profiles need compiler startup, a concrete pin map, and wired replay
for all five consumers. [Host targets and restrictions](docs/circuit-platforms.md#circuit-editor-chip-choices)

[Platform notes and replay commands](docs/circuit-platforms.md) · [Native W65C22 GPIO and motor control](docs/w65c22-gpio-motor.md) · [Native W65C22 I²C](docs/w65c22-i2c.md) · [Native Pico GPIO and motor control](docs/pico-gpio-motor.md) · [Native Pico I²C](docs/pico-i2c.md) · [Native Pico SPI and sensors](docs/pico-spi-sensors.md) · [Native Pico BMP280 and servo](docs/pico-bmp-servo.md)
[Native W65C22 SPI and sensors](docs/w65c22-spi-sensors.md)

### I²C sensor snapshots

The TCS34725, INA219, MPU6050, VEML7700, and SGP30 share a bounded
raw-snapshot interface. All five Pico firmware consumers pass two
cold boots on the same wired fixture. The wire trace covers endian
order, the MPU6050 burst, missing address handling, open-drain pin
ownership, and the SGP30 conversion wait. The host qualification uses
the Uno fixture and the same public field and error contracts.
[Sensor APIs, pin maps, and replay commands](docs/i2c-sensor-snapshots.md)

### Delivery order

1. **GPIO and time (CLIB07/08).** Start with the Arduino Uno button/resistor/LED bench already represented in CrispWright tests. Package one reusable GPIO/debounce operation and an editable CrispBASIC lesson. Use the existing digital GPIO and millisecond clock. Capture a released and a pressed input, an LED transition at a measured simulation time and an invalid-pin result. Include the same contract with a scripted transport for all five languages. Require a second language to drive the same circuit through the shared session before treating its interface as stable.
2. **I²C and the first driver.** Prove open-drain low/release and solved readback at controlled microsecond timing. Use the existing PCF8574 pin-edge model for byte write and read, then add interrupt behavior as a separate slice. Check pull-ups, address pins, START, STOP, ACK/NACK, repeated START, bounded clock stretch and recovery at the bus layer. State which cases the target/model supports. Add one display slice (I²C HD44780 with an explicit backpack wiring) and one sensor or time slice (DS3231 or BH1750, depending on repeatable installed fixtures). Build EEPROM separately with page-boundary and power/reset cases.
3. **SPI and measured inputs.** Qualify chip-select, mode, bit order and multi-byte transfer with MAX7219 and MCP3008 separately. Pair TMP36 with a measured reference and prove raw ADC and converted values against independent vectors. Add SSD1306 or parallel HD44780 as separate workloads. Report ROM/RAM, stack, transfer limits and timeout behavior on the compact profile before choosing buffers.
4. **Timed outputs and capture.** Add one servo route and a motor/encoder route. Follow with trigger/echo ultrasonic, then DHT and Dallas 1-Wire. Leave NeoPixel and tightly timed multiplexing until the clock and waveform capture are proven at the required resolution. Use a firmware timer, PIO or verified batched waveform facility where the host cannot meet an edge deadline.
5. **Grow by protocol and variant.** Admit more of the table one device at a time. Add a catalog row naming the exact kind, interface, pin mapping, model revision, driver and supported features, oracle, and executed language/target cells. Promote engine-only parts through editor placement or a supported sample route when wiring and readout are proven. A device slice is complete when all five frontends run its portable vectors and each can operate the device on at least one named Circuit route. Record a blocked language cell with its exact missing capability and keep that device open. Additional targets can qualify independently.

### Bindings and runtime contracts

CrispLib owns bounded freestanding C89 providers, independent vectors, module descriptors and language bindings. Keep register encoding, compensation, calibration and debounce algorithms host-independent. Start with the transport operations the first device needs. The runtime adapter supplies logical pins, monotonic time and, in later slices, the admitted ADC, bus and pulse operations. Keep transport identity and device state per instance. Use caller-owned bounded storage, integer status values and byte or word pairs for quantities that exceed EM22 or compact Logo's numeric range. Define error behavior for unavailable capability, timeout, NACK, invalid arguments and short buffers. One stateful operation should execute once even when its result is returned as multiple bytes. Use fake transport vectors and wire-backed tests against the same public binding.

| Consumer | Existing starting point | Hardware-facing milestone |
| --- | --- | --- |
| ACK EM BASIC | EM22/EM44 console and CrispLib ACK BASIC declarations/replays. | Link a C89 provider via the existing generated declarations and prove calls on an explicit Circuit-capable EM profile. Qualify MS-style BASIC argument and result marshalling on both models. |
| CrispBASIC | Code → Circuit digital GPIO with explicit whole-millisecond time and ownership. CrispLib has separate BASIC interpreter and compiled adapters. | Use the installed Circuit host first. Qualify the compiler's C89 provider link and native emitter separately. Add only the timing/transport operations proved by the next device. |
| CrispLogo | Interpreter and rich/compact compiler bindings for pure CrispLib providers. CrispWright's compact Logo EM console candidate is PR #2436. | Add a shared semantic binding for interpreter and compiler. Prove a Circuit host or Pico firmware callback with the same vectors. Check that the narrow numeric profile can report every admitted status and result. |
| Cowgol | Cgen and EM22/EM44 bindings, plus CP/M/DOS and hosted console routes. The documented imported Wasm application path refuses GPIO and timing. | Use the typed `.coh` and provider link first. Qualify an explicit EM Circuit transport with ACK, then a named native board path if needed. PRs #2441 and #2284 provide upstream integration context. |
| ACK Pascal | Standalone Pascal and linked C89 EM44 packages have execution evidence. EM22 and installed Code provider selection have their own pending work. | Qualify C89 transport via the packaged provider link and the same EM circuit session as ACK BASIC. Keep the standalone Pascal surface available for pure functions and qualify its hardware adapter separately if needed. |

A pure function replay in all five languages is the portable-provider gate. Each advertised hardware cell additionally needs actual pin or bus activity through a named simulator or board. Preserve the existing nine-consumer catalog for portable modules and attach hardware admission to route evidence. Reuse the [CRC-16 qualification inputs](abi/qualification/crisp.crc16.json), [ACK binding generator](tools/generate-ack-bindings.py) and [Pascal route catalog](abi/pascal-routes.json).

### Sources and test evidence

- Implement register maps, pin behavior and timing from the exact manufacturer's documentation. Keep revision, sections, vectors and chip/module variant in the admission record. For the first devices use [NXP UM10204](https://www.nxp.com/docs/en/user-guide/UM10204.pdf), [TI PCF8574](https://www.ti.com/lit/ds/symlink/pcf8574.pdf), [ADI DS3231](https://www.analog.com/en/products/ds3231.html), [ADI TMP36](https://www.analog.com/en/products/tmp36.html), [Microchip AT24C01C/02C](https://ww1.microchip.com/downloads/en/DeviceDoc/AT24C01C-AT24C02C-I2C-Compatible-Two-Wire-Serial-EEPROM-1Kbit-2Kbit-20006111A.pdf) and [Microchip MCP3008](https://www.microchip.com/en-us/product/mcp3008). Capture board wiring assumptions separately from the chip spec.
- Prefer small original providers. Evaluate MIT/BSD/Apache-2.0 implementations as independent oracles or as ports where they save work. Before using one, freeze its revision, inspect per-file licenses and dependencies, record whether it runs externally or ships, and carry required notices and hashes for shipped code. Derive expected frames, BCD values and waveform tolerances independently from datasheets or measured hardware. For BMP280, use Bosch's revision 1.26 register and compensation examples as the reference. Adafruit's MIT BMP280 implementation is an oracle candidate. Review its dependency licenses and compare its compensation outputs with Bosch's vectors before use. [Bosch BMP280 datasheet](https://www.bosch-sensortec.com/media/boschsensortec/downloads/datasheets/bst-bmp280-ds001.pdf) · [Adafruit BMP280 at 4af9a4e](https://github.com/adafruit/Adafruit_BMP280_Library/tree/4af9a4e49a7e2134def094aa0b7dc5a94387155c)
- Test core with deterministic byte, error and timing vectors and a scripted transport. Test the device model by driving solver pins under power and injecting environmental stimuli at a known simulated time. Run the real compiled or interpreted caller through the selected transport. Compare byte trace, waveform and observed device state. Include unpowered/disconnected cases, late data, reset, two instances and cancellation. Measure stack, linked bytes and per-device state on EM22 and the first native profile.
- Use [CrispWright's Circuit integration plan](https://github.com/CrispStrobe/crispwright/blob/main/PLAN.md) for run ownership, offline Chromium replay and board/adapter qualification. Bring one matching physical board and a second independent observation path into the evidence before claiming hardware equivalence.

## Pascal variant SDK for CrispWright

The standalone EM44 CRC-16 package supplies the provider source, symbol declarations and an editable example for ACK Pascal. Its package test compares two independent builds, runs the original and edited examples on native and Wasm-hosted EM44, and checks compiler diagnostics against the original source lines. [Package qualification](reports/2026-12-05/pascal-em44-package.md) The C89 package adds the linked provider, declarations, headers, vectors and an ACK compiler request. Its offline Chromium replay compares the original and edited programs with native ACK. [C89 qualification](reports/2026-12-05/pascal-em44-c89-package.md)

Follow the existing stack in order. [#13](https://github.com/CrispStrobe/CrispLib/pull/13) supplies standalone EM44 CRC and [#14](https://github.com/CrispStrobe/CrispLib/pull/14) adds C89. The [route catalog #15](https://github.com/CrispStrobe/CrispLib/pull/15) and [P5 #16](https://github.com/CrispStrobe/CrispLib/pull/16) both build on #14. Coordinate with the [ACK producer plan](https://github.com/CrispStrobe/ack/blob/main/PLAN.md#ack-pascal-deliverables-for-brickwright) and [CrispWright Code-tab plan](https://github.com/CrispStrobe/crispwright/blob/main/PLAN.md#pascal-variants-in-the-code-tab).

| Task | Finish when |
| --- | --- |
| **CLIB-PAS-01** Extend the qualified route catalog to another Pascal engine or model. | Add its descriptor, supplier execution receipt and exact image identity. Validate the package and reject the closest incompatible route. Preserve the nine-consumer catalog. |
| **CLIB-PAS-02** Extend both CRC packages to EM22. | A relocated sample prints `10673` for `123456789` on native and Wasm-hosted EM22. Missing providers, wrong-model objects and oversized buffers each trigger the expected diagnostic. |
| **CLIB-PAS-03** Integrate P5 from #16, then qualify one Pascual CRC program. | Record the emitted C dialect, runtime and executed checksum for Pascual, or the smallest failing source and diagnostic. Qualify P6/Pascaline and retro engines individually. |
| **CLIB-PAS-04** Assemble a release manifest for each qualified package. | A clean offline install verifies hashes, notices, sizes and source maps. Corrupting a member fails verification. |
| **CLIB-PAS-05** Replay the installed Pascal lesson after CrispWright pins the published provider-capable ACK package. | In disconnected Chromium, run `123456789`, edit the final digit to `8`, save the project and reopen in fresh storage. Require `10673` then `14736`, with the selected dialect and provider preserved. |

Run `python3 tools/pascal_routes.py` to validate the [route catalog](abi/pascal-routes.json) for the standalone and C89 EM44 providers. Each entry binds the module ABI, dialect, provider, target and runner to compiler and image identities and an execution receipt. The [relocated package test](tests/pascal/test-em44-package.py) verifies both native images and checks that editing the caller changes the checksum from 10673 to 14736. The [Pascal-P5 qualification](https://github.com/CrispStrobe/CrispLib/pull/16) supplies a candidate for the next catalog entry once its caller, P-code and P-machine identities are recorded together.

## Later work, one PR per slice

- **ABI and generated bindings (CLIB01/04/06/18).** Describe EM22, EM44 and a native host in machine-readable profiles. Generate one public declaration and its API documentation from the schema. Verify widths, argument passing and a rejected model mismatch with actual compilers.
- **Pascal modules and C99 (CLIB10/12).** Start with one source-mapped Pascal import and a duplicate or cyclic import test. For C99, take one feature needed by an admitted provider, add its smallest failing program to ACK and rerun strict C89.
- **New providers (CLIB09/11/15).** Audit one C or Pascal candidate slice, such as a PicoMath routine. Record per-file provenance, linked dependencies and resource limits. Admit it only after independent vectors run on a named target and its distribution includes the required notices.
- **Release inventory (CLIB13/15).** Generate a software bill of materials from one assembled SDK, including compiler-injected startup code, runtime libraries, examples and assets. Check every distributed file against its hash and notice. A missing or unreviewed entry must fail packaging.
- **Installation and debugging (CLIB13/14/16/17).** Start with one packaged module. Install from a local cache, show only compatible providers, step into and out of its source, stop, edit and rerun offline. Record the target, runtime and package revision.

## Definition of done for a portable module

Ship a bounded public contract, independent vectors, a callable fixture and a composed program for each of the nine consumers. Test invalid input and a missing provider where linking applies. Record target costs, exact frontend revisions and passing CI. Ship MIT, BSD, Apache-2.0 or other reviewed permissive sources, runtimes and assets. Keep copyleft and non-commercial dependencies out of distributed packages. Include hashes and notices in the distribution inventory. [Admission records](licenses/README.md)

When work lands, move its result and evidence link to [HISTORY.md](HISTORY.md). When reconciling an older PR, carry forward its outstanding tasks here and its completed measurements there.
