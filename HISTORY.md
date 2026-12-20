# CrispLib history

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
