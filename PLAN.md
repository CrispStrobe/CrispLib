# CrispLib work plan

[Completed work](HISTORY.md) · [Circuit qualification notes](notes/circuit-qualification.md) · [SDK qualification notes](notes/sdk-qualification.md)

## ELEGOO Uno R3 kit

- [ ] Run the [native kit examples](docs/uno-kit-native.md) on a physical Uno R3 and classic Nano. Start with supply and pin checks, then record UART output, oscilloscope traces for timed devices, and flash/stack margins with exact module and board variants.
- [ ] Finish the kit API gaps in [the inventory](docs/elegoo-uno-starter-kit.md#device-coverage-and-api-targets). Start with device-specific physical calibration for light and water modules, sound thresholds and sampling, HC-SR501 warm-up and motion events, RGB polarity and duty controls, and an Arduino SG90 facade with attach, calibrated angle and detach. Add a first wired program and simulator or hardware evidence for each route.
- [ ] Add bounds-checked block reads and update-on-change writes to the native EEPROM binding. Add cooperative timing for buzzer notes and relay pulses, with an explicit cancel-to-inactive operation.
- [ ] Extend display and input APIs with MAX7219 chaining, LCD entry direction and autoscroll, keypad hold events, and encoder edge capture. Match the reference behaviors listed in the [kit inventory](docs/elegoo-uno-starter-kit.md#device-coverage-and-api-targets).
- [ ] Extend the kit examples to the other language routes with the required transport. Start with CircuitPython DHT11 and Python keypad examples, then add ACK EM BASIC, CrispLogo and Cowgol for the native Uno examples. Link each qualified combination from its device page.
- [ ] Extend nRF24L01+ support with auto-ACK, retries and dynamic payloads and test with paired radios. Add a measured NEC transmit route with explicit carrier and timing. [Technology and language coverage](docs/elegoo-uno-starter-kit.md)

## Circuit peripherals for the five language consumers

- [ ] Add a coverage table and runnable quick start to each [device page](docs/circuit-api/README.md). Show the exact device variant, board, language and verification route. Link wiring and the compiler, provider and simulator revisions for each qualified row. For each gap, name the missing compiler, provider or replay.
- [ ] Publish and replay the installed Uno/Nano mixed SPI/I²C and 5 V I²C cards, plus the 3.3 V sensor snapshots. Check the installed images and pins against the qualification records. [Mixed and 5 V cards](https://github.com/CrispStrobe/brickwright/pull/2695) · [Sensor publication run](https://github.com/CrispStrobe/brickwright/actions/runs/49003307276)
- [ ] Register the ATmega328P target in the ACK driver. Build an independent GPIO input/readback program with the ordinary BASIC and Pascal runtimes. Record stack margins and Uno and Nano bootloader limits.
- [ ] Verify the installed micro:bit V2 sensor, 5 V I²C and mixed SPI/I²C cards and the Z80/CP/M sensor and 5 V I²C cards. Recheck Controller fullscreen and ESP32 engine identity against the exact installed engine before the combined release replay. [Previous publication run](https://github.com/CrispStrobe/brickwright/actions/runs/49027466263)
- [ ] Verify the published STC89C52RC GPIO and L293D gallery choices in all five languages and link the exact images from the device pages. Next, qualify I²C and SPI on that pin map. [Native STC89C52RC guide](docs/stc89-circuit.md)

<a id="qualify-native-microbit-gpio-and-motor-control"></a>

- [ ] Replay and link the installed micro:bit V2 GPIO and L293D gallery cards for all five languages. [Native firmware and fixture](docs/microbit-v2-circuit.md)

## Portable modules and SDK

- [ ] Finish fresh nine-consumer CI for [CRC-16 qualification inputs](abi/qualification/crisp.crc16.json). Apply the same stale-receipt regression to [search](abi/modules/search.json) and [sort](abi/modules/sort.json).
- [ ] Refresh worker replays for the five-module integration when it is ready to merge. Use the paired Brickwright and frontend revisions and record the passing receipts for the merge revisions. [Five-module integration](https://github.com/CrispStrobe/CrispLib/pull/12)
- [ ] Package both hex codecs for offline use. Compare two clean builds, run relocated C and Pascal round trips, and check diagnostics for a missing or altered provider.
- [ ] Record stack and static workspace for direct C and adapter calls on EM22 and CP/M-80. Start with INI, then cover GCD on zero and the longest remainder chain. [Stack probe](tools/measure-ini-stack.py)
- [ ] Verify ACK 8080 signed comparisons at both 16-bit extremes, including branches and stored Booleans. Replay sort and search before retiring the provider sign guard. [Existing reproducer](docs/sort-ack-cowgol.md#executed-coverage)
- [ ] Generate one public binding and its documentation from machine-readable EM22, EM44 and native ABI profiles. Exercise a rejected model mismatch. Separately test a source-mapped Pascal import with a cyclic or duplicate import and add one C99 feature gate needed by an admitted provider.
- [ ] Generate an SDK file inventory covering startup, runtimes, examples and assets. Reject an unreviewed or modified file. Use the packaged module to exercise offline install, compatible-provider selection, step, stop, edit and rerun. [Distribution and evidence rules](notes/sdk-qualification.md)

## Pascal variant SDK for Brickwright

- [ ] Qualify the standalone and C89 CRC packages on EM22 with native and Wasm-hosted execution. Reject missing providers, wrong-model objects and oversized buffers.
- [ ] Add or complete the exact Pascal-P5 route identity in the [catalog](abi/pascal-routes.json). Qualify a Pascual CRC example and record the emitted C dialect, runtime and checksum. Track P6/Pascaline and retro engines as separate routes.
- [ ] Assemble portable offline manifests and verify hashes, notices, file sizes and source maps after relocation. Check that a corrupted package member fails verification.
- [ ] Replay the installed Pascal lesson after Brickwright pins the provider-capable compiler. In disconnected Chromium, run the original, edit the final digit, save and reopen the project in fresh storage. Check the 10673 and 14736 checksums and verify the selected dialect and provider. [Brickwright Pascal integration](https://github.com/CrispStrobe/brickwright/blob/main/PLAN.md#pascal-variants-in-the-code-tab)
