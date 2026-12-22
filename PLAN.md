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

## Portable qualification inputs

- Extend the CLIB06/16 qualification input inventory to [search](abi/modules/search.json) and [sort](abi/modules/sort.json) in separate slices.
  *Done when:* all nine consumers supply fresh passing evidence for each scoped revision and stale receipts fail validation.

From the repository root, check the starting revision before editing. The second command validates catalog metadata. Run the affected [workflow commands](.github/workflows) to produce fresh evidence, then validate it with `--require-all --evidence PATH` (combined records from the same revision). Historical reports are evidence for their original revision, not this one.

```sh
python3 tools/generate-ack-bindings.py --check
python3 tools/check-catalog.py
python3 tests/catalog/test-coverage.py
```

## Installed portable providers

- Check the installed CrispWright worker against merged CrispLib #12.
  *Done when:* the worker pins the merged provider and a matching offline
  receipt covers each frontend. Reuse exact receipts before rebuilding.

## Next deliverables

| Task | Finish when |
| --- | --- |
| **Package the hex codecs offline** (CLIB02/03/13/15). Package both C providers, headers, Pascal sources, descriptors and notices. | Two clean builds produce identical contents. From a relocated unpacked SDK, C and Pascal each encode two bytes and decode them back. Removing a provider or changing a file yields a diagnostic naming the affected input. |
| **Measure adapter workspace** (CLIB05/08/16). Start with the INI binding on EM22 and CP/M-80. Measure GCD and its division helper on zero and a longest remainder chain. | Record stack high-water marks for the baseline, direct C caller and language adapter separately. Report static workspace, exact capacity and the first rejected input. [Existing stack probes](tools/measure-ini-stack.py) |
| **Verify signed comparison on 8080** (CLIB04/12). Run the [sort reproducer](docs/sort-ack-cowgol.md#executed-coverage) in ACK with −32768 and 32767 in both orders. | Branches and stored Boolean results agree on the 8080 runner. Rerun the CrispLib sort and search fixtures before retiring the sign guard. |

## Circuit peripherals for the five language consumers

CrispLib owns the providers, bindings, examples and device documentation.
CrispWright owns editor delivery, installed replay and publication. Use the
[API index](docs/circuit-api/README.md), [platform matrix](docs/circuit-platforms.md)
and [qualification history](HISTORY.md#circuit-qualification-through-22-december-2026)
to select a gap. The five Circuit consumers are ACK EM BASIC, CrispBASIC,
CrispLogo, Cowgol and ACK Pascal.

### CLIB-CIR-01 · Extended I²C native ports and Stop

- Port DS1307, MCP23017, DS1621, ADXL345 and SHT3x to STC89C52RC, Z80/CP/M
  and 65C02/W65C22, one processor family at a time. Reuse the board's existing
  open-drain transport, named bindings and extended I²C replay assertions.
  *Done when:* each board has five images per device, a checked memory and
  pin map, two cold boots and separate held-SCL and held-SDA cases per image.
  Record calendar readback, signed measurements, conversion timing and the
  MCP23017 pin state in the replay. Name any remaining unsupported variant.
  [Driver guide](docs/i2c-device-drivers.md)
- Exercise Stop during a live conversion and a busy or held bus. Cover the
  editable editor route and each advertised native engine independently.
  *Done when:* Stop releases I²C and timer ownership, the stopped program
  performs no further transaction, and a fresh run obtains a new sample.
- Select the next controller only after its startup, pin mapping, available
  peripheral transport and simulator are identified.
  *Done when:* the device page links actual wired replay for every advertised
  language and names the missing capability for each blocked combination.

### CLIB-CIR-02 · API conventions and device-page completeness

- Define a coherent sample, instance and error contract that works with
  16-bit integers. Use explicit units, ranges, bounded caller buffers and
  wide or split results as needed.
  *Done when:* every consumer passes negative-value and 32767/32768/65535
  boundaries, stale sample rejection, and two devices on a shared bus.
- Audit every README peripheral entry and device quick start in groups of
  five. Resolve API names to actual source, signatures, arguments, errors
  and equivalent examples in language tabs. Keep board setup on the device
  page and link exact compiler, provider and simulator receipts.
  *Done when:* a reader can identify wiring and a usable board/language
  route from a single device page. Generated documentation and links pass,
  and five-language quick starts replay on the routes they advertise.
  Include whole-string HD44780 output and named L293D motor operations.
- Review remaining editable and native examples for unexplained literals.
  Start with pins, addresses, channel/mode names, units and expected values
  in DAC, ADC, sensor and display lessons.
  *Done when:* every first use is explained in the runnable source or its
  setup, each lesson says what to observe and where, and changed examples
  pass wired replay with a meaningful visible or measured outcome.

### CLIB-CIR-03 · Named measurement and actuator APIs

- Expand native coverage for MCP4725, MCP3008, TMP36, BH1750 and INA219
  scaled readings, then qualify configurable TCS34725, VEML7700, MPU6050
  and AS5600 modes. Preserve raw APIs alongside millivolts, signed current
  and power, temperature, lux and angular units. Use a defined calibration
  and verify the corresponding simulator settings.
  *Done when:* each advertised language and board passes scale, rounding,
  range/overflow, NACK and signed/boundary checks with observable circuit
  output. Document the actual ADC reference and preserve coherent snapshots.
- Qualify BMP280 sampling presets and a separate SGP30 air-quality mode
  where the model can represent initialization, one-second sampling,
  warm-up and baseline. Keep raw SGP30 signals labeled as raw.
  *Done when:* mode-specific vectors and a wired sample prove the stated
  units, timing and failures. Require an explicit sea-level reference for
  any pressure-to-altitude example.
- Qualify persistent PWM, L293D speed and safe reversal, and calibrated
  RC servo hold on providers with a suitable timer. Retain finite pulses
  and frames for compact providers.
  *Done when:* the five languages demonstrate 0%, 25% and 100% duty,
  measured motor or servo motion, safe reversal, Stop and power-down
  on every advertised persistent route. Record timer and memory costs.

### CLIB-CIR-04 · Expansion, display, calendar and storage

- Extend PCF8574 masked/per-pin helpers, 74HC595/165 bit and chain
  operations, keypad events and maps, and seven-segment digit/point/blank
  to more native providers. Keep multiplexed digits on a separate fixture.
  *Done when:* arbitrary keypad wiring, ambiguous presses followed by
  release, latched shift order and LED current pass in the five supported
  callers. Qualify PCF8574 interrupts only on providers with the signal wired.
- Extend named HD44780 text/backlight, MAX7219 drawing and SSD1306/SH1106
  drawing to remaining native consumers. Keep the low-memory STC89
  page-streamed OLED path documented. Qualify the paired MAX7219 on
  STC89C52RC, Z80/CP/M and W65C22, including a 32-clock transfer and
  both independent panel positions.
  *Done when:* the two-panel connected and open-DOUT cases, LCD DDRAM
  boundaries and OLED clipping/addressing pass on each published route.
  Document display orientation, brightness and the expected visible result.
- Port the whole-date/time DS3231 calls and AT24C02 block operations to
  the remaining native providers. Keep optional oscillator, temperature,
  alarm and square-wave work scoped to models that can observe the behavior.
  *Done when:* calendar boundaries, invalid inputs, page crossings, partial
  failure, write polling and retention each have a wired firmware receipt.

### CLIB-CIR-05 · New parts, radio and compact runtimes

- Extend the native nRF24 caller-owned packet contract beyond the existing
  small hosted byte results. Start from the [packet API](docs/circuit-api/nrf24.md).
  *Done when:* each added adapter advertises supported payload widths and
  passes short/empty buffers, channel mismatch, FIFO, pin release and
  independent two-radio wired replay in its named language.
- Admit the next model-backed device in a bounded slice. Start with
  ultrasonic trigger/echo, then evaluate DHT and Dallas 1-Wire; defer
  NeoPixel, encoders, stepper, IR/PS/2 and high-rate display streaming
  until their timer, capture or bus requirements have measured support.
  *Done when:* the exact sidebar or engine part and variant, datasheet,
  transport, API and five-language programs are recorded, and valid,
  disconnected, timeout and checksum or timing cases pass as applicable.
  Separate physical loads and wiring-only parts from addressable devices.
- Audit later hardware in separate protocol slices. Group digital Hall, touch,
  PIR and tilt with GPIO; qualify thermistors, light, force and other analog
  parts against a named ADC reference. Evaluate VL53L0X, DS1302 and AT24C64
  as exact variants, TM1637/ST7920/ILI9341 as separate displays, and HC-05,
  DFPlayer and RF433 against their modeled transport.
  *Done when:* the inventory distinguishes gallery parts, engine-only
  models and wiring-only components. Each chosen device has a documented
  variant, observable feature set, and verified transport fixture.
- Finish compact target and language gaps, starting with the ordinary
  ACK ATmega328P BASIC and Pascal runtimes. Qualify explicit EM Circuit
  transport where advertised. Keep interpreter, compiler and shipped
  runtime routes separate.
  *Done when:* the compiler target is registered, an independent GPIO
  input/readback program passes, stack and image limits are documented,
  and missing or incompatible providers fail with a named diagnostic.

### CLIB-CIR-06 · Delivery, evidence and hardware scope

- Coordinate the installed test with the [CrispWright Circuit lane](https://github.com/CrispStrobe/crispwright/blob/main/PLAN.md#circuits-instruments-and-crisplib-peripherals--notes).
  Include the extended I²C batch, Uno/Nano bus and snapshot lessons,
  micro:bit V2 GPIO and mixed-bus lessons, Z80/CP/M bus lessons, micro:bit
  and STM32 paired MAX7219, and the standalone GPIO, display, BMP280
  and servo routes where publication evidence is still missing.
  *Done when:* the exact served version loads each intended schematic and
  language, editable source remains accessible, native Run and Stop work,
  and the record pins the app, board, UI, compiler, SDK and image.
- Keep physical routes in a separate evidence queue. When hardware
  qualification resumes, start with the L293D and a 5 V I²C fixture on
  matching hardware, then the STC89 I²C/SPI benches. Record actual wiring,
  voltage translation, timing, readings and failure behavior.
  *Done when:* measured values and safe stop behavior are repeatable on
  the named board and are linked from its device page. Current acceptance
  uses wired simulation.
- For each new or expanded API, record datasheet revision and section.
  Use original code or a pinned and license-reviewed MIT/BSD/Apache-style
  source as a port or independent oracle. Compare independent byte and
  timing vectors, real wired calls, power loss, reset, NACK and recovery.
  *Done when:* distribution notices are complete and the SDK links a
  reproducible C89, language and simulator receipt for every admitted route.

## Pascal variant SDK for CrispWright

Coordinate the remaining supplier and editor routes with the
[ACK producer plan](https://github.com/CrispStrobe/ack/blob/main/PLAN.md#ack-pascal-deliverables-for-brickwright)
and [CrispWright plan](https://github.com/CrispStrobe/crispwright/blob/main/PLAN.md#pascal-variants).

| Task | Finish when |
| --- | --- |
| **CLIB-PAS-01** Extend the qualified route catalog to another Pascal engine or model. | Add its descriptor, supplier execution receipt and exact image identity. Validate the package and reject the closest incompatible route. Preserve the nine-consumer catalog. |
| **CLIB-PAS-02** Extend both CRC packages to EM22. | A relocated sample prints `10673` for `123456789` on native and Wasm-hosted EM22. Missing providers, wrong-model objects and oversized buffers each trigger the expected diagnostic. |
| **CLIB-PAS-03** Admit the qualified P5 route to the catalog, then qualify one Pascual CRC program. | Record the emitted C dialect, runtime and executed checksum for Pascual, or the smallest failing source and diagnostic. Qualify P6/Pascaline and retro engines individually. |
| **CLIB-PAS-04** Assemble a release manifest for each qualified package. | A clean offline install verifies hashes, notices, sizes and source maps. Corrupting a member fails verification. |
| **CLIB-PAS-05** Replay the installed Pascal lesson after CrispWright pins the published provider-capable ACK package. | In disconnected Chromium, run `123456789`, edit the final digit to `8`, save the project and reopen in fresh storage. Require `10673` then `14736`, with the selected dialect and provider preserved. |

Run `python3 tools/pascal_routes.py` to validate the [route catalog](abi/pascal-routes.json) for the standalone and C89 EM44 providers. Each entry binds the module ABI, dialect, provider, target and runner to compiler and image identities and an execution receipt. The [relocated package test](tests/pascal/test-em44-package.py) verifies both native images and checks that editing the caller changes the checksum from 10673 to 14736. When adding the P5 row, bind the caller, P-code and P-machine identities from the [P5 execution receipt](reports/2026-12-05/pascal-p5-crc.json) together.

## Later work, one PR per slice

- **ABI and generated bindings (CLIB01/04/06/18).** Describe EM22, EM44 and a native host in machine-readable profiles. Generate one public declaration and its API documentation from the schema. Verify widths, argument passing and a rejected model mismatch with actual compilers.
- **Pascal modules and C99 (CLIB10/12).** Start with one source-mapped Pascal import and a duplicate or cyclic import test. For C99, take one feature needed by an admitted provider, add its smallest failing program to ACK and rerun strict C89.
- **New providers (CLIB09/11/15).** Audit one C or Pascal candidate slice, such as a PicoMath routine. Record per-file provenance, linked dependencies and resource limits. Admit it only after independent vectors run on a named target and its distribution includes the required notices.
- **Release inventory (CLIB13/15).** Generate a software bill of materials from one assembled SDK, including compiler-injected startup code, runtime libraries, examples and assets. Check every distributed file against its hash and notice. A missing or unreviewed entry must fail packaging.
- **Installation and debugging (CLIB13/14/16/17).** Start with one packaged module. Install from a local cache, show only compatible providers, step into and out of its source, stop, edit and rerun offline. Record the target, runtime and package revision.

## Definition of done for a portable module

Ship a bounded public contract, independent vectors, a callable fixture and a composed program for each of the nine consumers. Test invalid input and a missing provider where linking applies. Record target costs, exact frontend revisions and passing CI. Ship MIT, BSD, Apache-2.0 or other reviewed permissive sources, runtimes and assets. Keep copyleft and non-commercial dependencies out of distributed packages. Include hashes and notices in the distribution inventory. [Admission records](licenses/README.md)

When work lands, move its result and evidence link to [HISTORY.md](HISTORY.md). When reconciling an older PR, carry forward its outstanding tasks here and its completed measurements there.
