# CrispLib history

## 16 December 2026 — CircuitPython RF24 packet queue

A CircuitPython Pico example shares the RF24 Gallery packet protocol
with MicroPython. The adapter locks SPI for each command and releases
it after completion or a transfer error. Both transport roles exchanged
packets with a MicroPython peer in the bw-board `6704486e` replay.
[Installation and API](examples/circuit/nrf24/README.md#run-the-packet-queue-on-circuitpython)

## 16 December 2026 — MicroPython RF24 Gallery packet queue

A single MicroPython example uses the Pico and ESP32 wiring from the
Brickwright RF24 Gallery. It receives two queued packets on pipe 2 and
returns a three-byte ACK payload. The example ships in the Arduino ZIP
and its radio exchange passed against bw-board `6704486e` using the
extracted package.
[Wiring, run steps and expected output](examples/circuit/nrf24/README.md#replay-the-gallery-packet-queue-on-pico-or-esp32)

## 16 December 2026 — combined Uno ACK radio profile

The `nrf24-full` ACK profile fits multi-pipe receive, ACK data and the
hardware TX queue in one ATmega328P image. The C initiator and Pascal
responder switched between RX and TX and delivered queued packets in
both directions in bw-board.
[Build commands and wiring](examples/circuit/nrf24/README.md#use-network-and-queue-calls-in-one-ack-program)

## 16 December 2026 — queued nRF24L01+ transmission

MicroPython and the native Uno bindings can stage three hardware FIFO
entries, poll a drain, and retry after MAX_RT. ACK C, ACK Pascal,
CrispBASIC and CrispLogo sent ordered batches in bw-board. The Python
driver also exchanged queued packets with Uno firmware.
[Queue API and examples](examples/circuit/nrf24/README.md#queue-and-retry-a-batch)

## 16 December 2026 — native Uno RF24 network bindings

ACK C, ACK Pascal, CrispBASIC and CrispLogo can use multiple nRF24L01+
address pipes, ACK data, selective NO_ACK and radio settings. Wired
bw-board replays exchanged packets on pipes 1 and 2, including three
bytes of reply data on pipe 2.
[Programs and build profiles](examples/circuit/nrf24/README.md#exchange-acknowledged-packets-across-native-uno-receive-pipes)

## 16 December 2026 — Arduino RF24 network operation

CrispLib Arduino and MicroPython configure six receive pipes, per-packet
NO_ACK, ACK payloads, and radio settings. The Arduino wrapper also adds
queued transmission and RF diagnostics. The RadioNetwork sketch exercises
a shared-address pipe, its ACK payload, and queued transmission.
[Driver comparison and example](examples/circuit/nrf24/README.md#rf24-148-compatibility)

## 16 December 2026 — MicroPython nRF24L01+ packets

The MicroPython nRF24L01+ binding uses the same fixed and variable packet
configuration as the native driver. The wired headless replay checked two
Python radios and exchanged packets in both directions with Uno firmware.
[Pico and ESP32 wiring](examples/circuit/nrf24/README.md#send-from-micropython-on-pico-or-esp32)

## 16 December 2026 — Python NEC senders and MAX7219 qualification

The Python NEC encoder now drives Pico MicroPython PIO/DMA, ESP32
MicroPython RMT and Pico CircuitPython PulseOut examples. Host tests check
the wire bytes, repeat and packed Pico carrier. The MAX7219 candidate
passed full upstream qualification and all ten exact headless gallery
replays. [Python wiring](docs/circuit-api/ir-nec.md#send-from-python-on-pico-or-esp32) · [Brickwright integration review](https://github.com/CrispStrobe/brickwright/pull/2814)

## 15 December 2026 — NEC infrared transmission from Uno

The Uno and classic Nano can send standard NEC, a short hold repeat, and
extended NEC using Timer 2 on D3. The compiled ACK C, ACK Pascal,
CrispBASIC, CrispLogo and Arduino examples produced a 37.7 kHz carrier
in simulation. [Sender API, circuit and replay](docs/circuit-api/ir-nec.md#send-nec-from-an-uno-or-classic-nano)

## 15 December 2026 — variable-length nRF24L01+ packets

The paired Uno replay sends one-byte and 32-byte packets without changing
the radio configuration between packets. The portable receiver reports the
actual length and leaves an oversized packet queued so it can be read with
a larger buffer. [Radio guide](examples/circuit/nrf24/README.md#send-variable-length-packets)

## 15 December 2026 — nRF24L01+ acknowledgements and retries

C, Arduino, ACK Pascal and CrispBASIC can enable automatic acknowledgement
and set the retry count and delay. The paired bw-board replay exercised an
absent receiver, then received byte 14 after the second Uno came online.
The native replays include an ACK C sender and a CrispLogo receiver.
[Radio guide](examples/circuit/nrf24/README.md)

## 15 December 2026 — wired light and water calibration

The Uno calibration bench uses a wired photoresistor divider and an
exposed-trace water probe. ACK C, ACK Pascal, CrispBASIC and CrispLogo
read both ADC channels and convert changing probe readings to millimeters.
[Circuit and instructions](docs/circuit-api/analog-kit.md#run-the-simulated-uno-bench) · [Test results](notes/circuit-qualification.md#light-and-water-uno-bench)

## 15 December 2026 — wired Uno kit replays in bw-board

The ACK EM BASIC and Cowgol LCD1602, MAX7219, keypad and encoder examples
passed all eight wired headless replays with the MAX7219 cascade fix.
CrispLib gained a command to rebuild and replay both sets.
[Build commands](docs/uno-kit-native.md#verify-on-a-development-machine) · [Test results](notes/circuit-qualification.md#december-2026-wired-bw-board-checks-for-the-uno-kit)

## 15 December 2026 — ACK EM BASIC and Cowgol kit examples

The Uno kit added native ACK EM BASIC and Cowgol examples for LCD1602
entry modes, MAX7219 chaining, keypad holds and rotary encoder capture.
AVR8js replay verified all eight firmware images. The light, water and
sound examples also gained ACK C and CrispLogo builds with ADC, comparator
and serial replay coverage. [Build commands](docs/uno-kit-native.md) · [Verification](notes/circuit-qualification.md#december-2026-uno-kit-language-routes)

## 15 December 2026 — rotary encoder edge capture

The Uno kit added optional interrupt capture for rotary position while
foreground code runs, plus a debounced switch read. Native programs use
D10–D12, and the standalone Arduino sketch uses the kit lesson's D2–D4
pin map. Pico examples use MicroPython GPIO interrupts or CircuitPython
`rotaryio`. The native replay checks direction, detent divisors, polling
compatibility, switch bounce and the atomic position read across a byte
boundary. [Wiring and API](examples/circuit/elegoo-uno-kit/rotary-encoder.md) · [Verification](notes/circuit-qualification.md#december-2026-uno-kit-encoder-capture)

## 15 December 2026 — display controls and keypad hold

The Uno kit added MAX7219 chaining and parallel LCD1602 direction and
autoscroll to native ACK C, ACK Pascal, CrispBASIC and CrispLogo. The
MAX7219 replay checks chip order and independent state. The LCD replay
checks entry commands, DDRAM position and viewport shifts. The Pico
examples expose the same operations through MicroPython and CircuitPython.
The native keypad hold examples were also replayed in the four language
routes. [Native Uno programs](docs/uno-kit-native.md) · [Pico display programs](examples/circuit/elegoo-uno-kit/README.md#lcd1602-and-max7219-on-pico)

## 15 December 2026 — EEPROM records and cooperative outputs

The Uno kit added bounds-checked EEPROM blocks with update-on-change,
per-byte readback and progress on failure. Buzzer and relay examples can
run overlapping actions and cancel either output. Native Pascal and
CrispBASIC retain the byte and blocking APIs. AVR replays checked EEPROM
persistence and partial failures, plus timing, cancellation and inactive
output after a Timer1 configuration change.
[EEPROM records](examples/circuit/elegoo-uno-kit/eeprom-block.md) · [Timed outputs](docs/circuit-api/uno-kit-io.md) · [Replay details](notes/circuit-qualification.md#december-2026-uno-kit-eeprom-blocks-and-timed-outputs)

## 15 December 2026 — light and water calibration, sound sensing

The Uno kit package added light and water calibration from three measured
reference points and separate analog and digital sound sensing. Arduino,
native Pascal and CrispBASIC, MicroPython and CircuitPython have runnable
examples. AVR fixtures checked the calibrated lux and depth estimates,
software sound thresholds and independent comparator readback. The guides
show where to enter measurements taken with the installed sensors.
[Light and water](docs/circuit-api/analog-kit.md#estimate-light-in-lux-or-water-depth-in-millimeters) · [Sound module](docs/circuit-api/sound.md) · [Replay details](notes/circuit-qualification.md#december-2026-uno-kit-calibration-and-sound)

## 15 December 2026 — RGB LED, PIR and SG90

The Uno kit package added three Arduino sketches, native Pascal and
CrispBASIC programs, and Pico examples for MicroPython and CircuitPython.
RGB PWM replay covered both polarities and brightness levels. The PIR
replay covered warm-up and motion edges. The SG90 replay measured 20 ms
frames, calibrated pulse widths, and a quiet output after detach. All 15
Arduino sketches linked against Arduino AVR core 1.8.6.
[Kit examples](examples/circuit/elegoo-uno-kit/README.md) · [Native programs](docs/uno-kit-native.md) · [Replay details](notes/circuit-qualification.md#december-2026-uno-kit-rgb-pir-and-sg90)

## 15 December 2026 — ELEGOO Uno kit libraries and language bindings

CrispLib gained an installable Arduino package, an inventory of the March 2025 ELEGOO kit and its reference APIs, and examples for MicroPython and CircuitPython. The kit guide identifies the wired part variants and the capabilities of each binding. [Arduino install and examples](bindings/arduino/README.md) · [Kit inventory](docs/elegoo-uno-starter-kit.md) · [Python examples](examples/circuit/elegoo-uno-kit/README.md#python-boards)

Native ACK Pascal and CrispBASIC Uno firmware passed these simulator replays. The [native guide](docs/uno-kit-native.md) has the source programs, wiring, exact compiler revision, build commands and replay tools.

| Kit workflow | Recorded result |
| --- | --- |
| 5461AS and 74HC595, parallel LCD1602 | Four-digit output displayed 1.23 with blanking between digit selects. Parallel LCD replay read both expected lines. |
| Keypad, rotary encoder, ULN2003 and 28BYJ-48 | Replay covered keypad bounce and ghost rejection, encoder direction and switch, and eight half-steps in each direction followed by coil release. |
| DS1307, QMI8658C | The I²C fixture checked the RTC timestamp, IMU configuration and sample lock, all 14 IMU data bytes, and address fallback after NACK. |
| DHT11 and HC-SR04 | Scripted pulses produced measurements and exercised timeout, checksum and range failures. |
| NEC IR, MFRC522, nRF24L01+ | Replays covered standard, extended and repeat NEC frames, the RFID UID and SAK SPI transaction, and separate transmit and receive radio fixtures with CE and interrupt checks. |
| ADC, joystick and MF52D thermistor | Raw ADC reported 512, 768 and 512. The mapped joystick was 0 and 481 per thousand, the thermistor was 25.0 °C, and D2 read low. |
| Buzzers, relay and internal EEPROM | Output replays measured the active beep, passive tone and relay pulse through return to inactive. EEPROM replay checked reboot persistence, skipping writes to unchanged bytes, and distinct timeout and readback errors. |

## 6 December 2026 — native Circuit qualification and gallery candidates

Native fixtures used ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol and ACK Pascal on the documented AVR, RP2040, W65C22, STM32, micro:bit V2, Z80 and STC89C52RC profiles. Uno and classic Nano L293D cards were published. The Uno/Nano sensor and bus candidates, micro:bit V2 bus and sensor candidates, and Z80 sensor and 5 V I²C cards passed Chromium candidate checks. STC89C52RC had published ACK Pascal cards and native replay evidence in all five languages. [Board pins, timing and receipts](notes/circuit-qualification.md#native-board-benches)

## 6 December 2026 — hosted Uno device matrix

All five language routes passed wired Chromium replays for 15 peripherals. The final replay covered 75 device/language combinations, 45 Stop cases, five missing-pull-up cases and one ACK instruction limit. [Device matrix and pinned revisions](notes/circuit-qualification.md#hosted-uno-matrix)

## 6 December 2026 — combined offline worker and Pascal packages

The combined 18-module Brickwright worker passed both offline consoles after the Base64 pin repair, ceiling division and packed BCD integrations. [Base64 pin repair #19](https://github.com/CrispStrobe/CrispLib/pull/19) · [Ceiling division #25](https://github.com/CrispStrobe/CrispLib/pull/25) · [Packed BCD #27](https://github.com/CrispStrobe/CrispLib/pull/27)

The standalone and linked C89 EM44 CRC packages reproduced 10673 for the original caller and 14736 after an edit. The linked candidate preserved the selected provider after an offline Chromium save and reopen. Native and browser-hosted Pascal-P5 reproduced the checksum with the same P-code. [Standalone EM44](reports/2026-12-05/pascal-em44-package.md) · [Linked EM44](reports/2026-12-05/pascal-em44-c89-package.md) · [Pascal-P5](reports/2026-12-05/pascal-p5-crc.md)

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
