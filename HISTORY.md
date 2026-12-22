# CrispLib history

## Circuit qualification through 22 December 2026

Completion here refers to the measured scope of each entry. Publication of
the combined installed gallery is tracked separately in [PLAN.md](PLAN.md).

- DS1307, MCP23017, DS1621, ADXL345 and SHT3x have named APIs and native
  wired firmware evidence in all five Circuit languages on seven profiles.
  The four qualification reports record 175 firmware and board selections,
  with two cold boots and separate held-SCL and held-SDA cases per selection.
  [Uno and Nano](reports/atmega328p-extended-i2c-qualification.md) ·
  [Pico and Pico 2](reports/pico-extended-i2c-qualification.md) ·
  [STM32F030 and STM32G030](reports/stm32-extended-i2c-qualification.md) ·
  [micro:bit V2](reports/microbit-extended-i2c-qualification.md)
- The named quick starts for TCS34725, STM32 L293D, HD44780 20×4, SSD1306
  and SH1106 have five-language simulator evidence. Pico uses the same
  named motor and text operations. [Peripheral API guide](docs/peripheral-apis.md)
- The bounded TCS34725, INA219, MPU6050, VEML7700 and SGP30 snapshot
  interface passed two wired cold boots in all five Pico consumers and
  hosted Uno replay. [Snapshot contract and replay](docs/i2c-sensor-snapshots.md)
- Portable providers landed in [#12](https://github.com/CrispStrobe/CrispLib/pull/12).
  The Base64 pin repair [#19](https://github.com/CrispStrobe/CrispLib/pull/19),
  ceiling division [#25](https://github.com/CrispStrobe/CrispLib/pull/25) and
  packed BCD [#27](https://github.com/CrispStrobe/CrispLib/pull/27) merged.
  The combined 18-module worker replay passed offline in both consoles.

### Portable catalog and Pascal SDK evidence

- Gregorian civil date validation landed for all nine consumers in
  [#24](https://github.com/CrispStrobe/CrispLib/pull/24). The fixture covers
  month ends, leap-century boundaries and invalid dates. [Report](reports/2026-12-05/date-validation.md)
- [#26](https://github.com/CrispStrobe/CrispLib/pull/26) landed the nine-consumer
  CRC-16 qualification input inventory and stale-receipt regression.
- The [EM44 route catalog](https://github.com/CrispStrobe/CrispLib/pull/15)
  gained the standalone Pascal and C89 package descriptors. The
  [Pascal-P5 qualification](https://github.com/CrispStrobe/CrispLib/pull/16)
  verified the editable standalone CRC caller in native and offline Chromium
  replays, with matching P-code and seven-vector receipts.
  [P5 inputs and results](reports/2026-12-05/pascal-p5-crc.md)


The standalone EM44 CRC-16 package supplies the provider source, symbol declarations and an editable example for ACK Pascal. Its package test compares two independent builds, runs the original and edited examples on native and Wasm-hosted EM44, and checks compiler diagnostics against the original source lines. [Package qualification](reports/2026-12-05/pascal-em44-package.md) The C89 package adds the linked provider, declarations, headers, vectors and an ACK compiler request. Its offline Chromium replay compares the original and edited programs with native ACK. [C89 qualification](reports/2026-12-05/pascal-em44-c89-package.md)

### DS1307, DS1621, ADXL345, MCP23017 and SHT3x

- Add portable drivers and strict C89 protocol checks for the five devices.
  Record registers, units, errors and source paths in the [I²C driver guide](docs/i2c-device-drivers.md).
- Add CrispBASIC source bindings and verify all five command sequences in
  the interpreter with a scripted transport.
- Add named calls and a device-page example for each operation in all
  five Circuit consumers.
- Add selectable examples for Circuit and Code and qualify the hosted
  programs. The [qualification report](reports/extended-i2c-circuit-qualification.md)
  records 250 board/language runs, 25 Uno gallery programs and the 100-check seated replay.
- Compile native firmware for all five languages and replay it on Uno R3
  and classic Nano. The [ATmega328P qualification report](reports/atmega328p-extended-i2c-qualification.md)
  records 50 combinations with cold boots and held-bus tests.
- Compile native firmware for all five languages and replay it on Pico
  and Pico 2. See the [Pico and Pico 2 qualification report](reports/pico-extended-i2c-qualification.md).
- Compile native firmware for all five languages and replay it on
  STM32F030F4 and STM32G030C6. See the [STM32 qualification report](reports/stm32-extended-i2c-qualification.md).
- Compile native firmware for all five languages and replay it on
  micro:bit V2. The [micro:bit qualification report](reports/microbit-extended-i2c-qualification.md)
  records 25 firmware routes, 50 cold boots and 50 held-bus cases.

### Put board and language coverage on each device page

- Run the 20 hosted device-page programs through the wired Uno simulator in all five languages. Check exact console results and drive release on exit. Check measured GPIO and PWM timing, display and EEPROM contents, DAC voltage, servo pulses, and motor rotation against the authored fixtures. [100 quick-start results](docs/circuit-api/README.md#tested-quick-starts)

### Qualify native ACK EM BASIC and ACK Pascal on Uno and Nano

- Compile the named L293D fixture with both ACK consumers into resettable ATmega328P images. Record the compiler and provider revisions, flash and static SRAM, and motor timings on both profiles.
- Run both ACK consumers and the three existing native consumers on Uno and Nano. Check two cold boots, forward and reverse motion, coast and brake, enable low during direction changes, and Coast on Timer 1 failure.
- Publish the qualified Circuit gallery cards and verify the package against the checked HEX images and board profiles. [CrispWright release #2688](https://github.com/CrispStrobe/crispwright/pull/2688)

### Extend native Uno and Nano bus firmware to both ACK consumers

- Compile and link the bus provider with the ACK AVR backend. Qualify indirect C calls with integer and long results, static and assigned function pointers, and local symbol addresses across a 256-byte link boundary. Verify the UART receipt reads the intended flash string.
- Build examples in both ACK languages using the named APIs. Record the compiler and provider revisions, flash and SRAM measurements, and the startup and console runtime requirements for the fixture.
- Cold-boot each language twice on each board. Verify the matrix rows, ADC results, I²C receive data and NACK cleanup, OLED framebuffer, SPI chip selects and edge timing, and rejection of the first ADC measurement with MISO disconnected.
- Add all five native variants to the Uno/Nano picker. Test both chips in Chromium and update the five device pages and the platform matrix. [CrispWright gallery PR](https://github.com/CrispStrobe/crispwright/pull/2695)

### Qualify the 5 V I²C peripheral fixture on Uno and Nano

- Build standalone HEX images in all five languages and use whole-string LCD output. Document the 5 V pull-ups, addresses, timer reservation, and fixture runtime.
- Replay two cold boots per language and board. Check the LCD rows, expander LED, clock, DAC voltage, protected EEPROM, NACK, repeated START, and timeout and recovery for each held wire.
- Qualify the five Circuit gallery cards with schematic previews and the Uno/Nano picker in Chromium.
- Merge the cards into CrispWright main after the pinned bw-board CI passes. [CrispWright release PR](https://github.com/CrispStrobe/crispwright/pull/2695)

### Qualify five I²C sensor snapshots on Uno and Nano

- Build all five consumer programs as native ATmega328P HEX images. Keep the fixture source on named sensor calls and record flash and SRAM use.
- Check two cold boots on both boards, all five sensor wire receipts, VEML7700 clock limits, acquisition delays, and cache cleanup after NACK, wrong ID, unreadiness, and either CRC failure.
- Qualify the five Circuit gallery cards with a schematic, both board choices, and the visible UART receipt in Chromium. Link the five device pages and merge the batch. [CrispWright PR #2703](https://github.com/CrispStrobe/crispwright/pull/2703)

### Qualify native micro:bit GPIO and motor control

- Publish the supported revision, clock, pin map, simulated wiring, and firmware recipes. [Native micro:bit V2 wiring and builds](docs/microbit-v2-circuit.md)
- Boot native images from all five consumers in the wired replay. Verify button readback and debounce, LED current, L293D forward, reverse, coast and brake, enable ordering, and release after reset under load.
- Run all ten native GPIO and L293D cards in the installed local Circuit gallery with schematic previews, named firmware and simulated output. [Button, LED and motor replay](https://github.com/CrispStrobe/crispwright/blob/main/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#native-microbit-v2-gallery-replay)

### Qualify the five I²C sensors on micro:bit V2

- Compile the five named programs as native nRF52833 HEX files.
- Qualify TIMER1 against board time and GPIO direction and latch publication at SDA ACK transitions. Use the same stepping path in the CLI and the Circuits Editor.
- Pass two cold boots and four sensor fault cases per language. Check all five wire responses, acquisition waits, clock periods, NACK cache clearing, and high-impedance idle lines.
- Verify all five gallery cards and UART receipts in Chromium with the qualified candidate engine. Update the device pages and README.
- Publish the deterministic LabWired build. [LabWired release](https://github.com/CrispStrobe/cw-board/releases/tag/labwired-wasm-8a051879)
- Pass the [bw-board release evidence](https://github.com/CrispStrobe/cw-board/actions/runs/49015803146) and merge both verified pins in CrispWright. [CrispWright main](https://github.com/CrispStrobe/crispwright/commit/6598eb9db643d6d12d286069b63a545b76bd43fe)

### Qualify five 5 V I²C peripherals on micro:bit V2

- Build all five native firmware variants with named device APIs and whole-string LCD output. Link the pin map, sources and build recipe from the device pages.
- Verify GPIO feedback through matching shifter channels, including a disconnected-channel case and the existing direct 3.3 V route.
- Replay two cold boots and held and released SCL/SDA per consumer. Check the two supply domains, ACK/NACK, repeated START, LCD rows, expander LED, clock, DAC voltage, and EEPROM write protection.
- Open each native card with its schematic in Chromium and verify its serial receipt and device state.
- Pass the exact supplier CI and pin the qualified engine on CrispWright main.

### Qualify the mixed SPI and I²C fixture on micro:bit V2

- Document GPIO direction, voltage rails, timing, chip select polarity, and the edge pins reserved by the micro:bit board. Build native HEX from each of the five named API examples.
- Cold-boot every HEX twice in the wired simulator. Check SPI edges and chip selects, MAX7219 matrix rows, MCP3008 conversion, BH1750 lux, AS5600 angle, and the SSD1306 framebuffer.
- Disconnect MISO and hold SCL and SDA separately. Check the failure receipts and run the complete fixture after releasing SCL.
- Reproduce the SDA release failure and replay recovery with all five native firmware variants against the simulator fix.
- Pin the SDA recovery fix after its [supplier CI](https://github.com/CrispStrobe/cw-board/actions/runs/49034505654) passes.
- Replay all 35 wired cases against LabWired `71be0f25` after the engine update. [Per-consumer simulator results](docs/microbit-v2-spi-sensors.md#simulator-qualification)
- Open and run five Circuit cards with schematic previews in Chromium. Link the device pages to the firmware and simulator evidence.
- Pass the initial supplier checks and merge the five cards into CrispWright main.
- Reproduce the Controller fullscreen failure from the [combined build](https://github.com/CrispStrobe/crispwright/actions/runs/49027466263) and verify that the CHIP-8 screen fills the viewport while keyboard and mouse input still reach the guest.
- Qualify the ESP32-S3 flash and ESP32-S040 touch journeys in local Chromium with the pinned LabWired engine. Record the retained fixture release, executing engine, served assets, ROM hashes, guest output, and touch frames. [Local browser results](https://github.com/CrispStrobe/crispwright/blob/main/docs/ESP32-S3-4848S040-PLAN.md#local-browser-replay-on-labwired-71be0f25)
- Pass the local gate coverage, scope rearm, and wait census tests on CrispWright. Rerun the five groups of native micro:bit V2 Circuit cards using the pinned engine in Chromium. [All 25 card results](https://github.com/CrispStrobe/crispwright/blob/main/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#native-microbit-v2-gallery-replay)

### Qualify the five I²C sensors on Z80 / CP/M

- Build all five native CP/M programs and document the pin map, sources, and device APIs.
- Verify two cold boots and four injected faults per language on the wired Z80. Check the sensor bytes, repeated starts, NACK recovery, bus idle levels, and acquisition timing.
- Add all five Circuit gallery cards with schematics to CrispWright main and verify their CP/M programs in Chromium. [Gallery source](https://github.com/CrispStrobe/crispwright/commit/beb1cf35)

### Qualify five 5 V I²C peripherals on Z80 / CP/M

- Build all five native CP/M programs from the published sources and pin map.
- Pass cold boots, NACK and repeated START checks, held and released SCL and SDA, LCD text, expander LED current, clock result, DAC voltage, and EEPROM write protection.
- Open the five native programs from Circuit → Examples in Chromium. Check the schematic, LCD text, other device states, and console result. [CrispWright main](https://github.com/CrispStrobe/crispwright/commit/1cbc6ec3a2e77d74a342ea2af184b16de9a935bd)
- Link the device coverage and source guide from the CrispLib README. [Z80 I²C guide](docs/z80-i2c-peripherals.md)

### Qualify native STC89C52RC GPIO and motor control

- Build and run native ACK Pascal, ACK EM BASIC, CrispBASIC, and Cowgol firmware within the STC89C52RC flash budget. [Compiler and memory measurements](docs/stc89-circuit.md)
- Compile CrispLogo with the MCS-51 integer profile and pass both named Circuit replays within the STC89C52RC flash and RAM budgets.
- Rebuild the STC89 combined GPIO and motor workbench and eight Stop cards with the merged MCS-51 compiler from [CrispLogo PR #88](https://github.com/CrispStrobe/CrispLogo/pull/88). All nine images reproduced the shipped bytes and passed the wired test. [Build revisions and replay results](https://github.com/CrispStrobe/crispwright/blob/6cebc7ed47b2130de7eebb29b0e854acc7df11a7/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#native-compiler-rebuilds-for-stop-and-motor-examples)
- Rebuild the standalone STC89 GPIO, button/LED, PWM, and L293D cards with the merged MCS-51 compiler. Record the image hashes, flash and SRAM budgets, and card-specific wired checks. [Build and replay results](https://github.com/CrispStrobe/crispwright/blob/287b787266c9cc946630ac63c330c123f56c0538/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#standalone-gpio-display-and-sensor-rebuilds)
- Rebuild the shared standalone GPIO, display, and first sensor cards in both ACK languages for Uno and Nano and in CrispLogo for STC89. Run each card against its board-specific schematic and record the per-image compiler and SDK. [40 image build records](https://github.com/CrispStrobe/crispwright/blob/287b787266c9cc946630ac63c330c123f56c0538/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#standalone-gpio-display-and-sensor-rebuilds)
- Rebuild the remaining Uno/Nano ACK and STC89 CrispLogo cards for shift registers, seven-segment digit, keypad, SPI, and I²C. The batch added 71 compiler build records and passed 124 wired gallery routes, including five shared PCF8574 recovery fixtures. [Build revisions and replays](https://github.com/CrispStrobe/crispwright/blob/fe1fdd33ed7e8a416d944e6abf222723346c24f8/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#remaining-avr-and-stc89-native-device-firmware)
- Rebuild the first 39 Pico, Pico 2, and micro:bit V2 Circuit examples with the installed CrispBASIC SDK. The shared GPIO, motor, PWM, bus workbench, SSD1306 Stop, and servo Stop choices passed wired replay. [Firmware build and replay results](https://github.com/CrispStrobe/crispwright/blob/d9d14297de9a089c3b62f2b10e6350c8f3839636/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#crispbasic-rebuilds-for-pico-pico-2-and-microbit-v2)
- Rebuild the remaining 99 CrispBASIC device images on Pico, Pico 2, and micro:bit V2. The simulator replay covers the standalone devices, Stop cards, and each shared PCF8574 recovery circuit. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/a8555b5b57b0de6efa280d02c3fa8f66316206bd/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-crispbasic-device-rebuilds-for-pico-and-microbit)
- Rebuild the 92 STM32F030 and STM32G030 CrispBASIC gallery images and record their compiler and binary hashes. All 94 wired gallery routes passed, including GPIO, motor, display, sensor, Stop, and PCF8574 recovery fixtures. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/8fb6b7dfeb4186e8920bac2b6e2dbe611c38346a/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-crispbasic-device-rebuilds-for-stm32)
- Rebuild the 92 CrispBASIC gallery images for Z80/CP/M and 65C02/W65C22. Confirm the CP/M load address, Eater ROM map, and all 94 wired routes. Record the compiler and image hashes. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/98c018e48e3d70045958dc5afd13dd20d26de84f/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-crispbasic-device-rebuilds-for-z80-and-65c02)
- Rebuild the remaining 92 Uno/Nano and STC89 CrispBASIC gallery images. Verify all 141 wired routes, including Stop and recovery, and record the compiler, binary hashes, and board memory usage. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/effac6e1b3718623f17eeabf221a3497431ad7a4/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-crispbasic-device-rebuilds-for-uno-nano-and-stc89)
- Rebuild the 92 CrispLogo images for Uno/Nano and Eater 65C02. Verify all 141 wired routes and record the compiler, SDK, image hashes, and memory limits. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/a1c3f2f12e40fe8a74793fb73c73564c43728d5a/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-crisplogo-device-rebuilds-for-uno-nano-and-eater)
- Adopt compact C89 `forever` in CrispLogo main and rebuild the 92 STM32F030 and STM32G030 CrispLogo images. Verify all 94 wired routes and record the compiler, SDK, hashes, reset vectors, and memory limits. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/7bcec82b6f684ec98abeef958e37b7b8d6e0de6e/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-crisplogo-device-rebuilds-for-stm32)
- Rebuild the 92 Pico and Pico 2 CrispLogo images from the main compiler. Verify 94 wired routes, RP2040 UF2 boot placement, and RP2350 ELF load and entry addresses. Record the toolchain revisions and image hashes. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/fd6ed360648b03c95ccc16193ac061ab1d0d06bc/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-crisplogo-device-rebuilds-for-pico-and-pico-2)
- Rebuild the remaining 92 CrispLogo images for micro:bit V2 and Z80 CP/M. Verify 94 wired routes, the HEX and COM load maps, and the Z80 port assignments. Record build revisions and hashes. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/52c4e74c6988a4dc00acf8dd5a483f2bfbd7e802/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-crisplogo-device-rebuilds-for-microbit-v2-and-z80)
- Rebuild the 92 Cowgol images for Uno/Nano and STC89C52RC. Verify 141 wired routes, including Stop and I²C recovery. Record compiler, target tools, SDK, memory limits, and hashes. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/67fb08d37683bfab6fdc80efb889dc6834c478ec/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-cowgol-device-rebuilds-for-uno-nano-and-stc89)
- Rebuild 92 Cowgol images for STM32F030 and STM32G030. Verify 94 wired routes, including Stop and I²C recovery. Record build revisions, reset vectors, initial stack, flash and RAM ranges, and firmware hashes. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/522131ce54f94de065addef05d072320cb1b1f83/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-cowgol-device-rebuilds-for-stm32f030-and-stm32g030)
- Rebuild 92 Cowgol images for Pico and Pico 2. Verify 94 wired routes, including Stop and I²C recovery. Record build revisions, image hashes, the Pico UF2 boot layout, and the Pico 2 ELF load and entry addresses. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/7f4020abd60d5d2aaeb94a4b636aff80c6dd3f8b/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-cowgol-device-rebuilds-for-pico-and-pico-2)
- Rebuild 92 Cowgol images for micro:bit V2 and Z80 CP/M. Verify 94 wired routes, including Stop and I²C recovery. Record build revisions, reset vectors, the CP/M memory and I/O port maps, and hashes. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/d0aa7324c3e9edb8c2d219d496bcae0cd0221f0a/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-cowgol-device-rebuilds-for-microbit-v2-and-z80)
- Rebuild the remaining 46 Cowgol ROMs for Eater 65C02 and W65C22. Verify all 47 wired routes, including Stop and I²C recovery. Record compiler, SDK, target tools, interrupt vectors, the 32 KiB ROM and W65C22 maps, and hashes. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/ca0f6d97d846c7521e25cc0144253b4db6ff1601/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#complete-cowgol-device-rebuilds-for-eater-65c02)
- Rebuild 92 ACK EM BASIC and ACK Pascal ROMs for the G-Pascal 65C02 and W65C22 fixture. Verify all 94 wired routes, including Stop and I²C recovery. Record compiler, SDK and binary revisions, reset vectors, the ROM/RAM decode, and the W65C22 at `$7FF0`. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/c8ca150ea15695b4042b1a545c9d3833a2e941cc/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-g-pascal-65c02)
- Rebuild 92 ACK EM BASIC and ACK Pascal COM images for Z80 CP/M. Verify all 94 wired routes, including Stop and I²C recovery. Record build revisions, hashes, the COM and BSS bounds below BDOS, and ports `$40` and `$41`. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/f9e8fc871ce87056e8cdfb4ffab38eaf54bd1dbc/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-z80-cpm)
- Rebuild 92 ACK EM BASIC and ACK Pascal HEX images for micro:bit V2. Verify all 94 wired routes, including Stop and I²C recovery. Record build revisions, image hashes, the nRF52833 reset vector, and the flash and SRAM map. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/d42f54a244ae65d165dad60dd3a605fb3db99c55/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-microbit-v2)
- Rebuild 92 ACK EM BASIC and ACK Pascal images for STM32F030. Verify all 94 wired routes, including Stop and I²C recovery. Record build revisions, hashes, reset vectors, the flash and RAM bounds, and the Thumb peripheral provider map. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/1e542c6c3bf705b612378580d08405bad94275ea/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-stm32f030)
- Rebuild 92 ACK EM BASIC and ACK Pascal images for STM32G030. Verify all 94 wired routes, including Stop and I²C recovery. Record build revisions, hashes, reset vectors, the flash and RAM bounds, and the Thumb peripheral provider map. [Build revisions and simulator results](https://github.com/CrispStrobe/crispwright/blob/05aabd00c8f132fedc10295372fa24438f54a7b4/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-stm32g030)
- Rebuild 92 ACK EM BASIC and ACK Pascal gallery images for Pico. All 94 wired routes passed, including Stop and I²C recovery. [Build revisions, flash and SRAM bounds, and simulator results](https://github.com/CrispStrobe/crispwright/blob/1c213b3a1f3040373f367cf64a28540c1c9ed631/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-pico-rp2040)
- Rebuild 92 ACK EM BASIC and ACK Pascal images for Pico 2. All 94 wired routes passed, including Stop and I²C recovery. [Build revisions, ELF and UF2 load maps, and simulator results](https://github.com/CrispStrobe/crispwright/blob/f744ac403fa35d286dc6a55ea84d7eeaed12d154/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-pico-2-rp2350)
- Rebuild 92 ACK EM BASIC and ACK Pascal HEX images for STC89C52RC. All 94 wired routes passed, including Stop and I²C recovery. [Build revisions, flash and RAM bounds, and simulator results](https://github.com/CrispStrobe/crispwright/blob/77d19fc561707d05c8aa5e8bf4fb86079c1279be/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#ack-em-basic-and-ack-pascal-rebuilds-for-stc89c52rc)
- Integrate the two-panel MAX7219 Uno/Nano gallery card and the board pin from [PR #2814](https://github.com/CrispStrobe/crispwright/pull/2814). Ten wired routes and ten disconnected-DOUT cases passed. [Simulator results](https://github.com/CrispStrobe/crispwright/blob/213e687f7d85339068666c1716f71cb861ceb687/docs/CRISPLIB-CIRCUIT-QUALIFICATION.md#two-max7219-matrices-on-uno-and-nano)
- Publish [editable two-panel MAX7219 sources](docs/avr-spi-device-cards.md#two-max7219-matrices) and the [device API](docs/circuit-api/max7219.md) in all five languages. Reproduce all five AVR images byte-for-byte, verify the ten wired Uno/Nano selections with DOUT connected and open, and run all 40 editable Code combinations on the supported portable GPIO boards.
- Test the main-based [CrispWright integration](https://github.com/CrispStrobe/crispwright/pull/2833) with the new engine pin. All ten Uno/Nano combinations passed with DOUT connected and open. The installed browser build rendered both panels for all ten native choices and drove both panels from all five editable Nano programs through **Run in Circuit**.
- Land the [MAX7219 cascade timing fix](https://github.com/CrispStrobe/cw-board/pull/892). Both 386 floppy-export tests now include the blank-floppy source hash. The exact engine revision passed all five jobs in [upstream run 50032319703](https://github.com/CrispStrobe/cw-board/actions/runs/50032319703).
- Merge the [combined CrispWright gallery change](https://github.com/CrispStrobe/crispwright/pull/2833) into main after the [required source check](https://github.com/CrispStrobe/crispwright/actions/runs/50038673874) passed. The installed app rendered both panels for all 20 Uno, Nano, Pico, and Pico 2 language choices. The wired CLI replay passed all 20 connected cases and all 20 cases with DOUT disconnected.
- Qualify [native two-panel MAX7219 firmware on Pico and Pico 2](docs/pico-spi-device-cards.md#two-max7219-matrices). Build all five languages twice for each board and verify the wired circuits with DOUT connected and open. Record the pin map, level shifting, and firmware memory use.
- Qualify native two-panel MAX7219 firmware on [micro:bit V2](docs/microbit-v2-spi-device-cards.md#two-max7219-matrices), [STM32F030 and STM32G030](docs/stm32-spi-device-cards.md#two-max7219-matrices). Fifteen images reproduced byte-for-byte. The wired simulator checked each with both panels connected and with DOUT open. The board guides record the pin maps, 3.3 V level shifting, and flash and static RAM use.
- For all five consumers, measure button readback, LED current, L293D forward and reverse, coast and brake, enable ordering, and enable falling when simulated power is removed.

### nRF24L01+ Circuit qualification

- Add the C driver and five named Circuit bindings. Run the existing
  packet fixture under strict C89.
- Qualify the five bindings on a two-radio Circuit bench across all eight
  hosted MCU profiles. Publish the editable example and schematic in Circuit
  and Code. Verify delivery, retry failure on a channel mismatch, receive FIFO
  consumption, and pin release.
- Limit the hosted byte-oriented API to one- and two-byte static wire
  widths. At width two the second byte is zero padding. Keep full packets in
  the native C driver.

### Shift registers, keypad, display, and analog temperature

- Deliver five parts with named calls and a device page per part. Each page covers arguments, units, errors, wiring, and programs in all five languages.
- Offer editable Circuit and Code cards with the same wiring, five language choices, schematic previews, and a board picker limited to qualified pin maps.
- In offline Chromium, assert 74HC595 byte latching and measured LED current, 74HC165 bit order, all hexadecimal segment patterns, a live keypad press and release, and TMP36 conversions above and below zero.
- Replay the complete device-page programs on Uno R3 and the wired examples on each offered board.
- Publish the five Uno and classic Nano firmware examples and verify them on both wired ATmega328P profiles. [Build and replay](docs/atmega328p-gpio-peripherals.md)
- Publish the five Pico UF2 examples and qualify 3.3 V wiring, input changes, and disconnection faults. [Build and replay](docs/pico-gpio-peripherals.md)
- Publish the shift/ADC and keypad fixtures on STM32F030 and STM32G030, each with all five native programs. Verify shared-clock isolation, live temperature and key changes, idle keypad rows, and wiring faults. [Build and replay](docs/stm32-gpio-peripherals.md)
- Qualify nonconsecutive micro:bit V2 keypad pins, high-impedance rows, and column pull-ups. Publish the separate shift register, digit, and TMP36/ADC fixture and the five native programs for each bench. [Build and replay](docs/microbit-v2-gpio-peripherals.md)
- Publish the shift-register, digit, TMP36/ADC, and keypad firmware for STC89 and Z80/CP/M in all five languages. Replay normal operation, live input changes, and faults. STC89 releases each row through its quasi-bidirectional port. Z80 uses four low-side switches and column pull-ups. [STC89 build and replay](docs/stc89-gpio-peripherals.md) · [Z80 build and replay](docs/z80-gpio-peripherals.md)
- Export edited CrispBASIC for the STC89 and Z80/CP/M fixtures from Code. Build the ZIP with the board toolchain, load its result onto the original bench, and replay the compiled changes. Check the STC89 flash limit and the Z80 RAM and port map before attaching the image.
- Deliver the two 65C02/W65C22 fixtures in all five languages and package editable CrispBASIC exports. Verify segment current, shared SPI and shift clock, keypad row release, and bad wiring on the wired simulator. [W65C22 build and replay](docs/w65c22-gpio-peripherals.md)

### STC89 native I²C peripherals

- Deliver five dedicated 8 KiB fixtures for PCF8574, HD44780 16×2, DS3231, MCP4725 and AT24C02. Build and replay the five languages on every fixture.
- Decode the I²C frames, verify clock timing, test held SCL and SDA, and check the display, DAC voltage, clock state, expander LED, and EEPROM contents.
- Export and reload edited CrispBASIC for all five fixtures. Record the on-chip flash boundary, wiring, source and replay steps in the [STC89 I²C guide](docs/stc89-i2c-peripherals.md).

### STC89 native I²C sensor snapshots

- Deliver native TCS34725, INA219, MPU6050, VEML7700, and SGP30 Circuit examples with schematic previews and firmware in all five languages.
- Replay 25 firmware images across 100 wired cases. Check measurements, address NACK, the documented ID, readiness and CRC failures, and the VEML7700 clock range.
- Export, edit, rebuild, and reimport one CrispBASIC project per sensor. Link the named device API, wiring, sources, and replay commands from the [STC89 sensor guide](docs/stc89-sensor-snapshots.md).

### STC89 native SPI and I²C peripherals

- Deliver five device fixtures for MAX7219, MCP3008, BH1750, AS5600, and SSD1306 with native firmware in all five languages and schematic previews.
- Check SPI frames, display output, both ADC modes, I²C measurements, address NACK, held clock and data, and the MCP3008 conversion deadline in the wired simulator.
- Build edited CrispBASIC ZIPs, import their images, and verify the same wired fixtures. Link the named APIs, source, pin maps, and replay commands in the [STC89 SPI and I²C guide](docs/stc89-spi-peripherals.md).

### STC89 combined I²C and SPI workbenches

- Add STC89C52RC as a selectable chip on all three shared cards.
  Link the language sources, per-device APIs, wiring, and offline build
  commands in the [workbench guide](docs/stc89-i2c-workbenches.md).
- Fit all 15 language images in 8 KiB. Preserve Standard-mode I²C,
  the 3.3 V and 1.8 V branches, independent SPI chip selects and the
  ADC conversion deadline. Record the simulator and compiler versions,
  image sizes, fault replays, and editable CrispBASIC round trips in
  the [qualification report](reports/stc89-i2c-workbench-qualification.md).

### Analog and optical readings

- Add DAC and ADC millivolts, signed TMP36 temperature, lossless BH1750
  decimal parts, and INA219 voltage, current and power. Preserve the raw
  calls. Verify all five named language surfaces through the wired hosted
  Uno fixture. Verify the five programs compiled from CrispBASIC on the
  native STC89 simulator.
- Add physical-unit and full-width results for AS5600, BMP280, MPU6050,
  VEML7700 and TCS34725. Use software zero, fixed-point units and a typed sample
  under the existing default configuration. Exercise all five languages on
  wired Uno and Pico fixtures, and the five CrispBASIC programs as native
  STC89 firmware in the simulator.

### Displays, digital expansion, clock and storage

- Add debounced button polling and events, latch-preserving PCF8574
  output updates, per-bit 74HC595 output and 74HC165 input helpers, and
  keypad key states, events, and character lookup. Put the API and executable
  five-language quick starts on each device page. Verify the gallery calls
  on wired Uno and Pico and compile and replay CrispBASIC for all five
  devices in the native STC89 simulator.
- Add decimal-point and blank control for the 74HC595-driven digit,
  matrix fill, clear and row-mask drawing, whole-string text and backlight
  for both HD44780 sizes, and shared OLED pixel, clipped text and show for
  SSD1306 and SH1106. Verify all five language examples on wired Uno and
  Pico and compile and replay CrispBASIC for each display library on
  STM32F030 and STM32G030. Link the named calls from the README.
- Add a whole-date/time setter for DS3231 on the native STM32F030 and
  STM32G030 fixtures. Reject invalid dates before bus traffic, calculate the
  weekday, and set all seven registers in one transfer. Build and replay the
  five language programs on both profiles.
- Add bounded AT24C02C block reads and page-aware writes to the native C
  driver. Define the completed byte count and preserve the unread suffix on a
  failed read. Verify page crossings, the final byte, a protected chip, missing
  addresses, and write-completion polling.
- Add a bounded hosted I²C frame transport for up to nine outgoing
  bytes and fifteen incoming bytes, including write-address probes.
  Keep incomplete frames local to the run. Verify that only commit
  touches the bus, and qualify the DS3231 calendar in the five hosted
  languages across all eight editable controller profiles.
- Add hosted EEPROM block calls to all five Circuit languages. Define
  run-local buffer ownership and report completed bytes on failure. The
  Circuit and Code example spans three page writes and checks readback,
  missing addresses, and retention after a simulator power cycle on eight
  controller profiles. The native C fixture tests delayed write acknowledgment.
- Qualify named EEPROM block calls through all five native language
  routes on STM32F030 and STM32G030. Replay the installed images and rebuild
  the two CrispBASIC firmware exports.

### Make examples readable before running them

- Generate quick starts with named CrispBASIC arguments and explain
  positional arguments in CrispLogo, Cowgol, and ACK Pascal. Keep the
  quick start before the board compatibility table.
- Explain how each peripheral works and what to wire, run, and observe
  on its device page. Record units and ranges next to the named API.
- Audit the 1,274 native Circuit programs and 186 generated gallery
  programs for literal arguments, missing units, and expected results.
  Use the scan to prioritize review; it cannot judge a comment's accuracy.
  Clarify the DAC and representative bus, ADC, and sensor fixtures first.

### Choose a chip on each Circuit lesson

- Group native firmware and editable variants by lesson. The Chip and Language choices select the corresponding board and program, using the existing qualified wiring and firmware.
- Check every native catalog entry and board/language pair, including the shared AVR image on both Uno and Nano and the separate G-Pascal configuration for 65C02 variants.
- Check the picker in Chromium on native and editable routes. Keep portable source accessible in Code → Examples.

### Extend native display, BMP280, and servo coverage

- Add HD44780 20×4, buffered SSD1306 and SH1106, BMP280, and RC servo to Uno R3, classic Nano, and micro:bit V2. Serve the five languages from the same device cards.
- Add BMP280 to both STM32 profiles and the two buffered OLED examples to Pico. Publish the exact [board and API matrix](docs/native-display-sensor-servo.md).
- Check firmware output on each wired simulator, including complete display output, calibrated readings, PWM timing, and injected faults.
- Add standalone Pico BMP280 and servo firmware and standalone STM32F030/G030 servo firmware to their shared device cards. Check all 20 new board, device, and language choices, their wired behavior, and the four editable CrispBASIC exports.
- Add standalone HD44780 20×4 firmware, all five language choices and matching schematics to the Z80/CP/M and 65C02 device-card routes. Verify all four rows, address NACK, held SCL and SDA, and both editable CrispBASIC exports.
- Add full-buffer SSD1306 and SH1106 text to the Z80 and 65C02 cards in all five languages. Check the stack margin, all eight panel pages, display clipping, bus faults, and four editable CrispBASIC exports. Link the named drawing APIs and board wiring from the device references.
- Add HD44780 20×4, SSD1306 text, and SH1106 text as STC89 choices in the shared device cards. Fit each of the five consumers into the 8 KiB flash and on-chip RAM. Verify the four LCD rows, both OLED images and their clipping, I²C faults, schematics, and three editable CrispBASIC exports. [STC89 display APIs and builds](docs/native-display-sensor-servo.md#hd44780-ssd1306-and-sh1106-on-stc89c52rc)
- Add BMP280 snapshots to the STC89 card. Use the existing level-shifted I²C bus and qualify the fixed-width compensation against the host vectors. Done when all five toolchains fit the board and pass pressure, temperature, wrong chip ID, NACK, and held-line replays, and the edited CrispBASIC build replays on the same fixture.
- Add the STC89 RC servo adapter. Pick a timer that can coexist with the ACK UART and qualify pulse width, frame period, stop, and disconnected signal behavior. Done when the shared card offers five tested language routes and the API page records the wiring and timing.
- Add Pico 2 (RP2350) startup, pad mapping, I²C, and servo timing to the native simulator. Qualify Pico 2 on the five shared display, BMP280, and servo cards in CrispBASIC, CrispLogo, and Cowgol. [Pico 2 wiring and builds](docs/native-display-sensor-servo.md#pico-2-rp2350)
- Build RP2350 ARM firmware for ACK EM BASIC and ACK Pascal. Verify both languages across the five Pico 2 device cards, including the wired fault cases. [Rebuild and replay](docs/native-display-sensor-servo.md#pico-2-rp2350)
- Add the Pico 2 Code Editor ZIP profile. Edit each of the five CrispBASIC examples, build its RP2350 ELF and UF2 from the ZIP, and replay the imported result against the saved Circuit wiring.
- Add the level-shifted 5 V I²C fixture, mixed SPI/I²C fixture, and five I²C sensor snapshots to the Pico 2 chooser. Verify open-drain retries, SPI signal timing, full outputs, fault responses, and edited CrispBASIC ZIPs across those devices.
- Add individual PCF8574, HD44780 16×2, DS3231, MCP4725, and AT24C02 cards for Pico and Pico 2. Qualify 50 firmware routes using named APIs, ten edited CrispBASIC exports, and the same wired fixtures for cold boots, held lines, and disconnected devices. [Pico device cards and replay](docs/pico-i2c-device-cards.md)
- Add individual TCS34725, INA219, MPU6050, VEML7700, and SGP30 cards for Pico and Pico 2. Require 50 firmware routes, 200 wired runs including sensor fault cases, and ten edited CrispBASIC ZIP exports. [Pico sensor cards and replay](docs/pico-i2c-sensor-cards.md)
- Add individual MAX7219, MCP3008, BH1750, AS5600, and SSD1306 page-mode cards for Pico and Pico 2. Require 50 firmware routes, 210 wired cases for output, timing, and bus faults, and ten edited CrispBASIC ZIPs. [Pico SPI and I²C device cards](docs/pico-spi-device-cards.md)
- Add individual 74HC595, 74HC165, seven-segment digit, TMP36, and 4×4 keypad cards for Pico and Pico 2. Require 50 firmware routes, 150 wired simulator cases, and ten edited CrispBASIC ZIPs. Check displayed segment current, latched LEDs, input bit order, live analog and keypad changes, and disconnected or incorrect inputs. [Pico GPIO device cards](docs/pico-gpio-device-cards.md)
- Add individual PCF8574, HD44780 16×2, DS3231, MCP4725, and AT24C02 cards for Uno R3 and classic Nano. Require 25 shared HEX images, 50 board and language routes, 250 wired runs, and ten edited CrispBASIC ZIPs. [Uno and Nano I²C device cards](docs/avr-i2c-device-cards.md)
- Add individual TCS34725, INA219, MPU6050, VEML7700, and SGP30 cards for Uno R3 and classic Nano. Require 25 shared HEX images, 50 board and language routes, 300 wired cases, and ten edited CrispBASIC ZIPs. [Uno and Nano I²C sensor cards](docs/avr-i2c-sensor-cards.md)
- Add individual MAX7219, MCP3008, BH1750, AS5600, and SSD1306 page-mode cards for Uno R3 and classic Nano. Require 25 shared HEX images, 50 board and language routes, 210 wired cases, and ten edited CrispBASIC ZIPs. [Uno and Nano SPI and I²C cards](docs/avr-spi-device-cards.md)
- Add individual PCF8574, HD44780 16×2, DS3231, MCP4725, and AT24C02 cards for STM32F030 and STM32G030. Require 50 firmware routes, 250 wired runs, and ten edited CrispBASIC ZIPs. [STM32 I²C device cards](docs/stm32-i2c-device-cards.md)
- Add individual INA219, MPU6050, VEML7700, SGP30, and BH1750 cards for STM32F030 and STM32G030. Require 50 firmware routes, 280 wired cases, and ten edited CrispBASIC ZIPs. [STM32 I²C sensor cards](docs/stm32-i2c-sensor-cards.md)
- Add standalone MAX7219, MCP3008, AS5600, and SSD1306 page-mode cards for STM32F030 and STM32G030. Replay them with the existing BH1750 card across 50 board and language routes, 210 wired simulator runs, and ten edited CrispBASIC ZIPs. [STM32 SPI and I²C device cards](docs/stm32-spi-device-cards.md)
- Add individual PCF8574, HD44780 16×2, DS3231, MCP4725, and AT24C02 cards for micro:bit V2. Require 25 firmware routes, 125 wired runs, and five edited CrispBASIC ZIPs. [micro:bit V2 I²C device cards](docs/microbit-v2-i2c-device-cards.md)
- Add individual TCS34725, INA219, MPU6050, VEML7700, and SGP30 cards for micro:bit V2. Require 25 firmware routes, 150 wired runs, and five edited CrispBASIC ZIPs. [micro:bit V2 I²C sensor cards](docs/microbit-v2-i2c-sensor-cards.md)
- Add individual MAX7219, MCP3008, BH1750, AS5600, and SSD1306 page-mode cards for micro:bit V2. Require 25 firmware routes, 105 wired runs, and five edited CrispBASIC ZIPs. [micro:bit V2 SPI and I²C device cards](docs/microbit-v2-spi-device-cards.md)
- Add standalone PCF8574, HD44780 16×2, DS3231, MCP4725, and AT24C02 cards for Z80/CP/M. Require 25 firmware routes, 125 runs against the wired port decoder and latch, and five edited CrispBASIC ZIPs. [Z80 I²C device cards](docs/z80-i2c-device-cards.md)
- Add standalone TCS34725, INA219, MPU6050, VEML7700, and SGP30 cards for Z80/CP/M. Require 25 firmware routes, 150 wired runs, and five edited CrispBASIC ZIPs, including separate SGP30 CRC faults on the 1.8 V bus. [Z80 I²C sensor cards](docs/z80-i2c-sensor-cards.md)
- Add standalone MAX7219, MCP3008, BH1750, AS5600, and SSD1306 page-mode cards for Z80/CP/M. Require 25 firmware routes, 105 wired runs, and five edited CrispBASIC ZIPs, including missing LOAD and MISO, address NACKs, and held I²C lines. [Z80 SPI and I²C device cards](docs/z80-spi-device-cards.md)
- Add standalone PCF8574, HD44780 16×2, DS3231, MCP4725, and AT24C02 cards for 65C02/W65C22. Require 25 firmware routes across Eater and G-Pascal, 125 wired runs, and five edited CrispBASIC ZIPs. [65C02 I²C device cards](docs/w65c22-i2c-device-cards.md)
- Add standalone TCS34725, INA219, MPU6050, VEML7700, and SGP30 cards for 65C02/W65C22. Require 25 firmware routes across Eater and G-Pascal, 150 wired runs, and five edited CrispBASIC ZIPs. [65C02 I²C sensor cards](docs/w65c22-i2c-sensor-cards.md)
- Add standalone MAX7219, MCP3008, BH1750, AS5600, and SSD1306 page-mode cards for 65C02/W65C22. Require 25 firmware routes across Eater and G-Pascal, 105 wired runs, and five edited CrispBASIC ZIPs. [65C02 SPI and I²C device cards](docs/w65c22-spi-device-cards.md)
- Add individual 74HC595, 74HC165, seven-segment digit, TMP36, and 4×4 keypad cards on Uno R3 and classic Nano. Verify 25 shared HEX images and 50 chip and language routes, 150 wired simulator cases, and ten edited CrispBASIC projects. [Uno and Nano GPIO devices](docs/avr-gpio-device-cards.md)
- Add individual 74HC595, 74HC165, seven-segment digit, and TMP36 cards for STM32F030, STM32G030, and micro:bit V2. Verify 60 firmware routes, 165 wired runs, and 12 edited CrispBASIC projects. Keep the existing standalone keypad cards on all three boards. [STM32 and micro:bit GPIO devices](docs/stm32-microbit-gpio-device-cards.md)
- Add individual 74HC595, 74HC165, seven-segment digit, and TMP36 cards for STC89, Z80/CP/M, and W65C22. Verify 55 new firmware images, rerun the five existing STC89 TMP36 images, check all 60 routes with 210 wired cases, and rebuild 12 edited CrispBASIC ZIPs. [Retro GPIO devices](docs/retro-gpio-device-cards.md)
- Add standalone button input, digital LED, debounce, LED PWM, and PWM stop cards for Pico and Pico 2. Verify 50 firmware routes, 150 wired simulator cases, and ten edited CrispBASIC ZIPs. Check actual LED current, PWM period and duty, and the low output after the final pulse. [Pico basic GPIO cards](docs/pico-basic-gpio-cards.md)
- Add standalone button input, digital LED, debounce, LED PWM, and PWM stop cards for STM32F030 and STM32G030. Verify 50 firmware routes, 150 wired simulator cases, and ten edited CrispBASIC ZIPs, including current drawn by the LED, PWM timing, and a low output after the final pulse. [STM32 basic GPIO cards](docs/stm32-basic-gpio-cards.md)
- Add standalone button, LED, debounce, LED PWM, and PWM stop cards for Uno R3 and classic Nano. Verified 50 picker routes, 150 wired runs, and ten edited CrispBASIC projects. [Uno and Nano basic GPIO cards](docs/avr-basic-gpio-cards.md)
- Add the same five cards for micro:bit V2 with the nRF52833 provider. Qualify 25 firmware routes, 75 wired simulator cases, and five edited CrispBASIC projects. Preserve the existing continuous button and LED lesson as its own card. [Micro:bit V2 basic GPIO cards](docs/microbit-basic-gpio-cards.md)
- Add the five standalone GPIO and PWM cards for 65C02 with W65C22. Qualify 25 firmware routes across the Eater and G-Pascal maps, 75 wired runs, and five edited CrispBASIC projects. Measure LED current, Timer 1 ticks, PWM timing, and a low output after the final pulse. [65C02 basic GPIO cards](docs/w65c22-basic-gpio-cards.md)
- Add the five standalone GPIO and PWM cards for Z80/CP/M. Qualify 25 firmware routes, 75 wired runs, and five edited CrispBASIC projects. Check the external pull-up, LED current, PWM timing, and the low output after the last pulse. Replay invalid settings and the 0% and 100% duty cases. [Z80 basic GPIO cards](docs/z80-basic-gpio-cards.md)
- Add the five standalone GPIO and PWM cards for STC89C52RC. Qualify 25 firmware routes, 75 wired runs, and five edited CrispBASIC projects. Check button press and release, timing, inverter-driven LED current, and stable output after completion. [STC89 basic GPIO cards](docs/stc89-basic-gpio-cards.md)

### Extend the continuous button and LED card

- Generate continuous examples from the qualified debounce lessons
  for Uno, Nano, Pico, Pico 2, both STM32 profiles, 65C02, and Z80.
  Keep the existing micro:bit V2 and STC89 choices. Compile all five
  languages, exercise repeated button transitions and open wires, and
  verify LED current before and after powering the circuit off. Open
  all ten board choices in the gallery and rebuild edited CrispBASIC
  projects on the eight added boards.
  [Wiring, sources, and compiler requirement](docs/continuous-button-led.md)

### Finish the standalone servo and pressure sensor board choices

- Add the RC servo on the W65C22 Timer 1 and Z80 latch fixtures.
  Run all five languages on both boards. Check pulse width, frame period,
  shaft movement, final low state, the open signal, and the W65C22 timer
  failure. Rebuild and replay an edited CrispBASIC project on each board.
  [Wiring, build commands, and sources](docs/retro-servo.md)
- Add BMP280 to both retro fixtures. Verified ten Circuit choices,
  60 wired runs, and two edited CrispBASIC exports with the address
  strap changed to 0x76. The replays checked the 3.3 V sensor supply,
  chip ID, trim reads, subzero temperature, pressure, cache invalidation,
  address NACK, and bus release after held SCL and SDA.
  [Wiring, build commands, and sources](docs/retro-bmp280.md) ·
  [Device API coverage](docs/circuit-api/bmp280.md).

### Five-library completion gate simulator results

| Library | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal | Electrical acceptance |
| --- | --- | --- | --- | --- | --- | --- |
| Button and GPIO | Pass | Pass | Pass | Pass | Pass | Contact bounce and released/pressed reads, debounce vectors, measured LED current and invalid pin |
| LED/GPIO PWM | Pass | Pass | Pass | Pass | Pass | Period/high time, steady 0% and 100%, invalid values and Stop |
| L293D motor channel | Pass | Pass | Pass | Pass | Pass | Signed shaft motion, coast, brake, disable-before-direction and release |
| PCF8574 expander | Pass | Pass | Pass | Pass | Pass | Address straps, released input and driven output, NACK and stuck bus |
| HD44780 character LCD | Pass | Pass | Pass | Pass | Pass | Initialization from reset, addressed text, error propagation and repeat initialization |

### Second five-library batch simulator results

| Library | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal | Electrical acceptance |
| --- | --- | --- | --- | --- | --- | --- |
| DS3231 | Pass | Pass | Pass | Pass | Pass | Repeated START, seven-byte snapshot, leap-day rollover, oscillator-stop flag and negative temperature |
| MCP4725 | Pass | Pass | Pass | Pass | Pass | A0-selected address, 12-bit register round trip, measured analog output and NACK |
| AT24C02 | Pass | Pass | Pass | Pass | Pass | Random reads, byte writes on adjacent pages and at address 255, write-protect strap and NACK |
| MAX7219 | Pass | Pass | Pass | Pass | Pass | Mode 0 register latching, all eight rows, scan limit, intensity and display-test state |
| MCP3008 | Pass | Pass | Pass | Pass | Pass | Three-byte mode 0 frame, measured divider voltages, full-scale and differential codes |

### Third five-library batch simulator results

| Library | ACK EM BASIC | CrispBASIC | CrispLogo | Cowgol | ACK Pascal | Electrical acceptance |
| --- | --- | --- | --- | --- | --- | --- |
| BH1750 | Pass | Pass | Pass | Pass | Pass | ADDR high, cycle settle delay, 40,000 lx decoded from the two-byte measurement, NACK |
| AS5600 | Pass | Pass | Pass | Pass | Pass | 270° raw and filtered readings, magnet status, AGC and magnitude, repeated START |
| SSD1306 | Pass | Pass | Pass | Pass | Pass | Initialization, page-addressed pixel bytes, last address in page 7 and invalid bounds |
| BMP280 | Pass | Pass | Pass | Pass | Pass | SDO high, chip ID, trim reads, −12.50 °C and 98,760 Pa, cache invalidation on NACK |
| RC servo | Pass | Pass | Pass | Pass | Pass | 1 ms and 2 ms high pulses in 20 ms frames, measured shaft movement and Stop |

## 20 December 2026 — native nRF24 packet boundaries

The C driver rejects a static send wider than the configured payload
before changing the radio. Reading an empty RX FIFO returns zero and
leaves the caller's buffer intact. The strict C89 fixture covers these
cases, short static sends, short receive buffers, and 32-byte dynamic sends.
[Packet buffer contract](docs/circuit-api/nrf24.md#native-c-packet-buffers)

## 16 December 2026 — native peripheral Stop on 65C02 and Z80/CP/M

The eight peripheral Stop lessons build for the 65C02/W65C22 and Z80/CP/M
fixtures in all five languages. The continuous builds use existing named
device APIs and preserve their fault exits.
[Wiring, device APIs, and replay](docs/retro-peripheral-stop.md)

## 16 December 2026 — native peripheral Stop on STC89C52RC

The eight peripheral Stop lessons build within the 8 KiB flash limit in
all five languages. The continuous builds use the existing named device
APIs and preserve their fault exits.
[Wiring, device APIs, and replay](docs/stc89-peripheral-stop.md)

## 16 December 2026 — native peripheral Stop on micro:bit V2

The eight peripheral Stop lessons build for the micro:bit V2 breakout in
all five languages. The continuous builds use existing named device APIs
and preserve their fault exits.
[Wiring, device APIs, and replay](docs/microbit-peripheral-stop.md)

## 16 December 2026 — native peripheral Stop on STM32F030 and STM32G030

The eight peripheral Stop lessons build for both STM32 profiles in all five
languages. The continuous builds use the existing device APIs and preserve
their fault exits. [Wiring, device APIs, and replay](docs/stm32-peripheral-stop.md)

## 16 December 2026 — native peripheral Stop on Pico and Pico 2

The eight peripheral Stop lessons build for the RP2040 Pico and RP2350 Pico 2
in all five languages. The continuous builds use the existing device APIs
and preserve their error exits.
[Device APIs, wiring, and simulator replay](docs/pico-peripheral-stop.md)

## 16 December 2026 — native peripheral Stop on AVR

Eight continuous Stop lessons now build for Uno and classic Nano
in all five languages. The examples repeat the named device API calls
and preserve their error exits.
[Device APIs, build, and wired replay](docs/avr-peripheral-stop.md)

## 16 December 2026 — I²C recovery lesson

The PCF8574 recovery lesson adds independent SCL and SDA switches to
the ten native board fixtures. The Circuit Editor uses the existing
PCF8574 firmware in all five languages. The editable Code lesson
prints the transfer status from the named PCF8574 binding.
[Wiring, instructions, and simulator replay](docs/i2c-bus-recovery.md)

## 15 December 2026 — combined I²C and SPI workbenches on STC89

The three shared workbenches gained a selectable STC89C52RC circuit and
firmware in all five CrispLib languages. The 8 KiB examples use named
peripheral functions and keep their simulated outputs after the program
finishes. [Wiring, sources, and API links](docs/stc89-i2c-workbenches.md) ·
[Qualification report](reports/stc89-i2c-workbench-qualification.md)

## 15 December 2026 — combined I²C and SPI workbenches on Pico

The original RP2040 Pico gained 5 V I²C peripherals, mixed SPI and I²C,
and I²C sensor snapshot routes in all five CrispLib languages. Both Pico
boards now share a named snapshot example with a separate 1.8 V SGP30
branch. [Guides and test evidence](reports/pico-i2c-workbench-qualification.md)

## 15 December 2026 — combined I²C workbenches on 65C02

The two shared I²C cards gained W65C22 firmware in all five languages.
The snapshot lesson uses named sensor calls. The peripheral, snapshot,
and mixed SPI/I²C lessons support editable CrispBASIC project exports.
[Wiring, language sources, and API links](docs/w65c22-i2c-workbenches.md) ·
[Qualification report](reports/w65c22-i2c-workbench-qualification.md)

## 15 December 2026 — GPIO and motor workbench

The combined button, LED PWM and L293D lesson gained Uno, classic Nano
and 65C02 Circuit routes in all five languages. The wired simulator
checked the normal run, a held button and two timer-stall cases.
[Wiring and sources](docs/gpio-motor-workbench.md) ·
[Qualification report](reports/gpio-motor-workbench-qualification.md)

The later micro:bit V2, STC89C52RC and Z80/CP/M routes brought the
shared lesson to all ten board choices.
[Simulator results](reports/gpio-motor-ten-boards-qualification.md)

## 5 December 2026 — ceiling division qualification

All nine consumers counted 256 blocks of 128 bytes for a 32,767-byte payload. The host C oracle checked every valid pair, and native and browser Pascal-P5 reproduced the same P-code. The installed and injected Brickwright SDKs each passed 68 fresh offline worker sessions. The 17-module branch snapshot combines 86 fresh execution records and 67 matching earlier records. [Qualification report](reports/2026-12-05/ceildiv.md) · [Catalog snapshot](reports/2026-12-05/ceildiv-seventeen-modules.jsonl)

## 5 December 2026 — packed BCD qualification

The packed BCD decoder passed through all nine consumer entry points. The catalog on its integration branch contains 99 validated module/consumer pairs. This run executed 69 pairs and reused 30 matching records from the preceding ten-module snapshot. The standalone Pascal provider also decoded all 256 bytes in native and browser-hosted Pascal-P5. [Supplier PR #27](https://github.com/CrispStrobe/CrispLib/pull/27) · [Report and revision pins](reports/2026-12-05/bcd_decode.md) · [Catalog records](reports/2026-12-05/bcd_decode-eleven-modules.jsonl)

## 5 December 2026 — ten modules on main

At [`1e49185`](https://github.com/CrispStrobe/CrispLib/commit/1e49185ba2e6a08053ace94a3a82daccec778f0f), the catalog contained ten modules and 90 passing module/consumer records. The nine entry points were C, Pascal, Modula-2, ACK BASIC, Cowgol, CrispBASIC, CrispLogo, Brickwright JavaScript and Brickwright Python. Eight modules had standalone classical Pascal implementations. Pascal used the C providers for JSON and INI. Each report identifies the target, runner and downstream revision exercised. [Catalog receipt](reports/2026-12-05/base64_encode-ten-modules.jsonl)

| Module on main | Result and evidence |
| --- | --- |
| CRC-16/CCITT-FALSE | Standalone Pascal and linked C produced `29B1` for `123456789`. Streaming, empty and binary inputs ran through the public bindings. [CRC guide](docs/crc16.md) · [Consumer receipts](reports/2026-12-05/crc16.jsonl) |
| Signed 16-bit lower-bound search | All nine entry points returned an insertion position and a found flag, including for duplicate keys. [API](docs/search.md) · [Two-module receipts](reports/2026-12-05/search-and-crc16.jsonl) |
| Signed 16-bit range sort | The host oracle checked 27,082 ranges. CP/M-80 testing exposed a signed-comparison issue at the integer extremes. The shipped provider handles opposite signs explicitly. [Execution report](reports/2026-12-05/README.md#bounded-sort-search-and-crc-16) · [8080 reproducer](docs/sort-ack-cowgol.md#executed-coverage) |
| Explicit-state PRNG | The four-module programs generated values, sorted and searched them, and checked the output with CRC. The full signed 16-bit seed domain also ran on target interpreters and emulators. [API](docs/prng.md) · [Qualification](reports/2026-12-05/README.md) |
| Bounded hexadecimal decoder | The host checked all 65,536 input-octet pairs against an independent decoder. Both Pascal providers ran every possible output byte on seven guest routes. [Qualification](reports/2026-12-05/hex.md) |
| Bounded JSON tokenizer | Admitted the MIT jsmn provider for a 127-byte, 12-token profile. All nine consumers executed token queries and composed them with the preceding modules. [Qualification](reports/2026-12-05/json.md) |
| Bounded INI lookup | Admitted the BSD-3-Clause inih provider. The exercised direct C caller on CP/M-80 peaked at 318 stack bytes with static input and output. [Qualification](reports/2026-12-05/ini.md) |
| Saturating Q8.8 multiplication | C89 and standalone Pascal implemented nearest rounding with ties away from zero. The host oracle covered every pair of signed 16-bit operands. [Qualification](reports/2026-12-05/q8.md) |
| Strict Base64 decoder | Qualified canonical padding, exact in-place decoding and preservation of the destination on errors. [Qualification](reports/2026-12-05/base64.md) |
| Canonical Base64 encoder | All nine consumers encoded, decoded and used the recovered bytes. The C oracle covered all 65,792 one- and two-byte inputs. The direct CP/M-80 application grew by 1,061 image bytes and used 60 stack bytes. [Qualification](reports/2026-12-05/base64_encode.md) |

The first five modules reached `main` through the [CRC integration](https://github.com/CrispStrobe/CrispLib/pull/1) and the [hex decoder integration](https://github.com/CrispStrobe/CrispLib/pull/5), which carried the accumulated search, sort and PRNG work. The original [sort](https://github.com/CrispStrobe/CrispLib/pull/3) and [PRNG](https://github.com/CrispStrobe/CrispLib/pull/4) PRs closed separately.

### Tooling and admission

- Generated ACK declarations cover Pascal, Modula-2 and C adapters. CI checks regeneration, rejects unsupported signatures and requires a successful execution record per module and consumer. Seven modules also fingerprint additional inputs such as vectors, declarations and adapter sources. [ACK schema](abi/bindings/ack-v1.json) · [Qualification inventories](abi/qualification)
- The qualification suites exercised native and Wasm-hosted EM22/EM44, Linux i386, emulated CP/M-80 and DOS86, Cowgol Cgen and application Wasm, BASIC and Logo interpreters and compilers, and offline Brickwright workers. The per-module reports identify which routes ran and which revision supplied the installed frontend. [Execution reports](reports/2026-12-05) · [Worker integration](docs/brickwright.md)
- Original sources carry the MIT license. The two admitted upstream providers have inventories, retained notices, pinned source hashes and reversible portability patches. [License](LICENSE) · [Third-party inventory](licenses/README.md)

### Qualification recorded on proposed revisions

- **Pascal packages.** The ACK EM44 standalone CRC package and Brickwright lesson shared a 2,912-byte editable source. The C89-backed package reproduced the original and edited checksum with a provider-capable ACK compiler. Reopening the edited project in Chromium reproduced the result. The supplier route schema and Pascal-P5 CRC replay were developed on this stack. [Standalone package](https://github.com/CrispStrobe/CrispLib/pull/13) · [C89 package](https://github.com/CrispStrobe/CrispLib/pull/14) · [Route catalog](https://github.com/CrispStrobe/CrispLib/pull/15) · [P5 replay](https://github.com/CrispStrobe/CrispLib/pull/16) · [Edited project replay](https://github.com/CrispStrobe/brickwright/pull/2322)
- **Hexadecimal output.** The proposed encoder passed round trips through all nine APIs. Native and offline browser-hosted Pascal-P5 compiled the same standalone Pascal programs to byte-identical P-code. The direct CP/M-80 sample grew by 501 image bytes and 28 measured stack bytes. [Pinned encoder report](https://github.com/CrispStrobe/CrispLib/blob/95d842b51456cfff1761de0c7101e833bf8b7c12/reports/2026-12-05/hex_encode.md)

### Integer square root qualification on PR #23

C89 and standalone Pascal now have a checked floor root for inputs 0 through 32,767. Nine consumers executed it. The native and disconnected-browser Pascal-P5 compilers produced the same P-code for the vector table and the edited caller. The full 16-module matrix records 144 verified pairs. [Test report and frontend pins](reports/2026-12-05/isqrt.md) · [Supplier PR](https://github.com/CrispStrobe/CrispLib/pull/23)

### Gregorian date validation on PR #24

All nine calendar consumers executed date validation for years 1–9999. C89 passed 3,959,604 comparisons across every supported month. Native and offline Pascal-P5 agreed on every vector and on an edited leap-century caller. The installed JavaScript and Python worker SDKs added 59 bytes to the calendar Wasm image. The catalog records 114 fresh executions and 30 matching earlier records. [Qualification, frontend PRs and target costs](reports/2026-12-05/date-validation.md) · [Supplier PR](https://github.com/CrispStrobe/CrispLib/pull/24)

### Five modules combined in PR #12

[PR #12](https://github.com/CrispStrobe/CrispLib/pull/12) carries five modules that were qualified on separate branches. The local ACK runs of the combined C, Modula-2, BASIC and Pascal programs call all of them in one process on EM22 and EM44.

| Module | Result and evidence |
| --- | --- |
| Streaming CRC-8/SMBUS | All nine consumers executed the checked byte-step API. The C and standalone Pascal providers matched all 65,536 transitions against polynomial long division. On CP/M-80 the module added 161 image bytes and 18 measured stack bytes. [Report](reports/2026-12-05/crc8.md) |
| Gregorian month length | February has 28 days in 1900 and 29 in 2000 for civil years 1–9999, in all nine consumer APIs, with measured ACK link costs. [Report](reports/2026-12-05/calendar.md) |
| Integer GCD | `gcd(84,30)` gives 6 and `gcd(0,32767)` gives 32767 in all nine languages on the 15-bit profile. [Report](reports/2026-12-05/gcd.md) |
| Lowercase hexadecimal encoder | All nine public entry points executed a round trip through the existing decoder. Pascal-P5 reproduced the standalone Pascal vectors natively and in disconnected Chromium. [Report](reports/2026-12-05/hex_encode.md) |
| 16-bit population count | The two-octet API covers the full unsigned word on signed 16-bit frontends. The host C and both ACK Pascal providers passed exhaustive comparisons. The CP/M application added 195 image bytes and 16 measured stack bytes. [Report](reports/2026-12-05/popcount16.md) |

The [original design and candidate surveys](https://github.com/CrispStrobe/CrispLib/blob/1e49185ba2e6a08053ace94a3a82daccec778f0f/PLAN.md) preserve the architectural rationale, library shortlist and earlier handoffs. Open work is in [PLAN.md](PLAN.md).
