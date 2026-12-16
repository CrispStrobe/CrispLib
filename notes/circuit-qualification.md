# Circuit qualification

[Open circuit tasks](../PLAN.md#circuit-peripherals-for-the-five-language-consumers) · [Device APIs](../docs/circuit-api/README.md) · [Board profiles and build commands](../docs/circuit-platforms.md) · [Transport ABI](../docs/circuit-peripherals.md)

## December 2026 wired bw-board checks for the Uno kit

### Combined ACK RF24 build

At bw-board `c0f56e330995e96d378b327377b2f59ee7092a35`, the ACK C
initiator queued bytes 14 and 15 for pipe 2, using NO_ACK on byte 15.
The ACK Pascal responder returned ACK bytes 42, 43 and 44 and received
byte 16 on pipe 1. It then queued 21 and 22, which the C initiator
received in order on pipe 2. Both 16 MHz Uno models used D9–D13 and a
separate 3.3 V radio supply. The old ACK network and queue profiles
also passed against CrispBASIC receivers.

| Firmware | Flash | Static SRAM | Classic Nano application flash remaining |
| --- | ---: | ---: | ---: |
| ACK C initiator | 30,571 bytes | 110 bytes | 149 bytes |
| ACK Pascal responder | 30,657 bytes | 158 bytes | 63 bytes |

The ACK staging revision was `133377403cb63bae6b4adc21b988fb3e95ce3311`.
The flash check uses 32,256 bytes for the Uno R3 and reports when an
image exceeds the classic Nano's 30,720-byte limit. Physical radio
qualification remains open.
[Builds and replay](../examples/circuit/nrf24/README.md#use-network-and-queue-calls-in-one-ack-program)

### Queued nRF24L01+ transmission

At bw-board `c0f56e330995e96d378b327377b2f59ee7092a35`, the native Uno
senders in ACK Pascal, ACK C, CrispBASIC and CrispLogo queued 14, 15 and
16. Each sender rejected a fourth packet with −7 and retained the entire
FIFO after five retries with no peer. After the receiver started, the
same FIFO drained in order and CE returned low. The Pico/ESP32
MicroPython driver replay also checked a mixed NO_ACK and ACK batch,
retention on timeout, and recovery after a simulated SPI failure. Python
sent queued 1- and 32-byte packets to native Uno firmware and received
the same lengths from an ACK Pascal sender.

The native sender images used 27,915 flash bytes in ACK Pascal, 27,495
in ACK C, 6,866 in CrispBASIC and 17,128 in CrispLogo. The toolchain
revisions match the network replay below. Physical radios remain an
open qualification step.
[Programs and replay](../examples/circuit/nrf24/README.md#queue-and-retry-a-batch)

### Native Uno RF24 network bindings

At bw-board `c0f56e330995e96d378b327377b2f59ee7092a35`, ACK Pascal sent
to CrispBASIC and ACK C sent to CrispLogo. Each pair used two virtual
16 MHz ATmega328P boards with separate 3.3 V nRF24L01+ supplies and
D9–D13 wiring. On both runs, pipe 2 received byte 14 and returned
`42 43 44`. It also received byte 15 using NO_ACK. After changing the TX
address, the sender sent `16 17` to pipe 1. The receiver reported
`2 14`, `2 15`, and `1 16 17`.

The ACK AVR staging was `133377403cb63bae6b4adc21b988fb3e95ce3311`,
CrispBASIC was `572d0992947e64df237e06d0179c4506b76ea345`, CrispLogo
was `dec2508e6e8c3096f70c847ed3d27351fb697e4a`, and AVR-GCC was 9.5.0.
The new ACK network profile uses 30,637 flash bytes for Pascal and
30,471 for C. The classic Nano's 30,720-byte limit leaves 83 and 249
bytes respectively. CrispBASIC used 8,070 bytes of flash and CrispLogo
20,288. Physical radio tests remain open.

The original pipe-0 Pascal-to-CrispBASIC replay confirmed the absent-peer
retry limit and delivered 1- and 32-byte packets. The re-packaged
Arduino RadioNetwork sketch also compiled for the classic Nano.
[Wiring, profiles and replay](../examples/circuit/nrf24/README.md#exchange-acknowledged-packets-across-native-uno-receive-pipes)

### RF24 1.4.8 network interoperability

The Arduino ZIP's RadioNetwork sketch compiled for the Uno R3 and the
classic Nano with Arduino AVR Boards 1.8.6. Two simulated Unos exchanged
packets with each driver in each role, using CrispLib and a separately
built local RF24 1.4.8 library. The bw-board revision was
`c0f56e330995e96d378b327377b2f59ee7092a35`.

Both interoperability runs used 2 Mbps, channel 42 and four-byte
addresses. Pipe 2 received byte 14 and returned ACK data 42, 43, 44.
It received byte 15 without an ACK and then a queued packet containing
bytes 16 and 17. Fifteen bw-board tests passed across the nRF24 and AVR SPI
suites, including idle and active simulated carrier detection.

The MicroPython driver replay covered the same network settings with
two Python peers. Its fixed and variable packet replays also exchanged
packets with ACK Pascal and CrispBASIC Uno firmware. A native Uno pair
confirmed the absent-peer retry limit and delivery of 1- and 32-byte
packets. [Wiring and replay](../examples/circuit/nrf24/README.md#rf24-148-compatibility)

### NEC infrared sender

The 16 MHz Uno transmitter uses Timer 2 fast PWM on D3. The compiled ACK C,
ACK Pascal, CrispBASIC, CrispLogo and Arduino examples each emitted standard
address `00`, command `45`, one short repeat, then extended address `1234`,
command `A5`. The replay used AVR8js `0.21.1-bw.1` and bw-board
`8f0446c24129635667ffe560d8c825f9d428d96c`.

| Simulated D3 measurement | Result |
| --- | --- |
| Carrier | 37,736 Hz at 32.1% duty |
| Standard NEC frame | 67.894–67.896 ms |
| Repeat frame | 11.793–11.797 ms |
| Standard-to-repeat start interval | 110.99–111.20 ms |
| Extended NEC frame | 64.475–64.479 ms |

The wired 1 kΩ and LED bench drew 3.17 mA in its first simulated mark. An
imported Circuit Designer bench also ran the ACK Pascal image with 2,427
rising edges and the emitter ending off. The busy-timer test reserved
Timer 2 and verified status −2 with no D3 transitions.

The AVR builds used ACK AVR staging
`133377403cb63bae6b4adc21b988fb3e95ce3311`, CrispBASIC
`572d0992947e64df237e06d0179c4506b76ea345`, CrispLogo
`dec2508e6e8c3096f70c847ed3d27351fb697e4a` and AVR-GCC 9.5.0. The ZIP
example compiled for Uno and classic Nano with Arduino AVR Boards 1.8.6
at 4,076 bytes of flash and 305 bytes of globals. These are simulation
and build results. Physical carrier measurement and optical reception
remain open. [Wiring and replay](../docs/circuit-api/ir-nec.md#send-nec-from-an-uno-or-classic-nano)

The Python examples reuse the NEC wire timings with hardware output on
ESP32 MicroPython RMT, Pico MicroPython PIO/DMA and Pico CircuitPython
PulseOut. Host tests recover both address formats from their transmitted
spaces and check every Pico carrier period plus the low tail. These
checks cover the encoder and packed output. The Python firmware and LED
links still need physical replay. [Python examples](../docs/circuit-api/ir-nec.md#send-from-python-on-pico-or-esp32)

### nRF24L01+ paired Uno link

The [paired replay](../tools/test-uno-kit-nrf24-paired.mjs) used bw-board
`a3de34bbff40a9eed4465d99d8c13f77811e0714`, AVR8js `0.21.1-bw.1`, two
16 MHz ATmega328P instances and two nRF24L01+ models on channel 76. Each
radio had a 3.3 V rail and CE/CSN/SPI on D9/D10/D11–D13. The sender
reported MAX_RT before the receiver started, flushed its failed payload,
then sent byte 14 with no retry once the receiver was listening. The
receiver read one byte 14.

| Firmware pair | Retries when the receiver was absent |
| --- | --- |
| ACK Pascal sender, CrispBASIC receiver | Five at 4 ms |
| CrispBASIC sender, ACK Pascal receiver | Five at 4 ms |
| ACK C sender lowered to AVR, CrispLogo receiver | Five at 4 ms |
| Arduino RadioLink sender and receiver | Three at 750 µs |

The native builds reused the verified ACK AVR staging
`133377403cb63bae6b4adc21b988fb3e95ce3311`, CrispBASIC
`572d0992947e64df237e06d0179c4506b76ea345`, CrispLogo
`dec2508e6e8c3096f70c847ed3d27351fb697e4a`, and AVR-GCC 9.5.0. The Arduino
AVR Boards 1.8.6 package compiled the extracted ZIP sketch for Uno and
classic Nano. The Uno sender used 4,768 bytes of flash and the receiver
used 4,818 bytes. SPI tests also checked FIFO retention on MAX_RT, retry
counters, and suppression of a duplicate delivery. This is ideal-air
simulation evidence. Physical retry timing and interference remain open.
[Nordic product specification](https://devzone.nordicsemi.com/cfs-file/__key/communityserver-discussions-components-files/4/nRF24L01P_5F00_PS_5F00_v1.0.pdf)

### nRF24L01+ variable-length packets

The paired replay used bw-board `8f0446c24129635667ffe560d8c825f9d428d96c`
and the same 16 MHz Uno target, 3.3 V radio wiring and pinned native
toolchains as the ACK replay above. It compared all bytes of the packet
at the receiving radio and checked UART output after the firmware drained
the FIFO.

| Firmware pair | Receiver UART |
| --- | --- |
| ACK Pascal sender, CrispBASIC receiver | `1 14 14`, then `32 71 102` |
| ACK C sender lowered to AVR, CrispLogo receiver | `1 14 14`, then `32 71 102` |
| Arduino RadioPackets sender and receiver | `1 14 14`, then `32 71 102` |

The packaged Arduino AVR Boards 1.8.6 sender compiled for Uno and classic
Nano at 5,218 bytes of flash and 391 bytes of globals. The Uno receiver
used 5,418 bytes of flash and 379 bytes of globals. The dynamic ACK Pascal
and ACK C sender images occupied 23,377 and 23,031 bytes respectively.
The rebuilt fixed-mode ACK Pascal sender and CrispBASIC receiver also
passed the original byte-14 replay. SPI model tests checked two queued
widths and rejected an ACK across mismatched payload modes. Portable C
tests checked buffer capacity, invalid width and recovery. Hardware tests
remain open.
[Variable-length examples and replay](../examples/circuit/nrf24/README.md#send-variable-length-packets)

### MicroPython nRF24L01+ packet interop

The CPython-hosted MicroPython driver sent SPI transactions and CE/CSN
levels to wired nRF24L01+ models in bw-board `8f0446c24129635667ffe560d8c825f9d428d96c`.
The replay exercised fixed widths, dynamic widths, five retries and MAX_RT
with no listener, and rejection of mismatched modes. It checked the
preserved head packet after a capacity error, the receive flush after a
corrupt length, CSN release after an SPI failure and the transmit timeout.

The driver sent the one- and 32-byte packets to native CrispBASIC on a
16 MHz ATmega328P instance and received those same packets from native
ACK Pascal on a second instance. The Pico and ESP32 examples still need
board execution and RF measurements.
[MicroPython wiring and replay](../examples/circuit/nrf24/README.md#send-from-micropython-on-pico-or-esp32)

### MAX7219 cascade fix and eight-image replay

Both languages ran through the ATmega328P debug adapter and wired models
at bw-board `7281181186e8412d809d017cfb1579b34a277997`. Byte-identical
builds reproduced the far-matrix failure in the installed engine. The fix
shifts DIN in on rising CLK, updates DOUT on falling CLK and settles the
wire to the next chip before it samples. LOAD latches each chip's word.
The engine tests passed 13 cases across RTC, MAX7219 and AVR SPI, including
the DOUT phase and both model orders in a two-chip chain.

| Fixture | ACK EM BASIC | Cowgol | Expected wired result |
| --- | --- | --- | --- |
| LCD1602 entry modes | Pass | Pass | `ABCDE` and `123 !` in four-bit mode with viewport offset zero |
| MAX7219 chain | Pass | Pass | Both matrices awake with independent row data and intensities 4 and 2 |
| Keypad hold | Pass | Pass | Key 5 and one hold reported on each of two presses |
| Encoder capture | Pass | Pass | Positions 2 and 1 followed by switch press and release |

The engine test covers headless fixtures. The keypad model handles one key
at a time, and the encoder replay advances in 100 µs slices during turns.
[Build and replay command](../docs/uno-kit-native.md#verify-on-a-development-machine)

### Brickwright Uno and Nano gallery candidate

Brickwright `c00028c96d` adds the two-panel circuit with ACK EM BASIC and
Cowgol firmware for the Uno R3 and classic Nano. The candidate used
bw-circuit-ui `857bb812` and bw-board `78e0cbe4`, which applies the cascade
fix to Brickwright's `d822f190` dependency pin. All four gallery choices
selected the matching circuit and firmware. A focused Chromium run of
the Circuit canvas checked the exact lit pixels on both panels. The ten
existing single-panel replays also passed on the same dependencies.

### Brickwright integration pin and five-language gallery

The December integration moved its baseline to bw-board `0c208c6e`
with the transducer DC seed fix. The MAX7219 change was reapplied on that
baseline and published as bw-board `67fe8f37`. Brickwright candidate
`571b247001` pins that revision and adds ACK Pascal, CrispBASIC and
CrispLogo to the two-panel card. All ten combinations passed the wired
gallery replay. It checks all 24 UART reports and both matrices' row
data, brightness and shutdown state. The fresh root install also passed
the pinned package byte checks and the single-engine resolution check.
The packaged editor built at `571b247` passed all ten Chromium gallery
replays, including selection, firmware attachment and the exact lit
pixels. The original qualification passed the vector and corpus jobs
and failed 11 source checks that parsed quoted workflow conditions.
bw-board `af6f28ca` applies the correction from PR #890. All 29 tests in
the three affected suites passed locally. The engine sources and its
package manifest match the previously tested revision. Brickwright
candidate `eefb4a0b22` pins the refreshed revision. The rerun passed
all five jobs and Brickwright's exact-pin evidence and metadata checks
passed. The candidate then passed all ten headless gallery cases with
its pinned board engine and Circuit Designer revisions. Packaged editor
validation remains on the earlier engine-equivalent candidate.
[Original CI](https://github.com/CrispStrobe/bw-board/actions/runs/49634412937) · [Passing full qualification](https://github.com/CrispStrobe/bw-board/actions/runs/49651546652) · [Integration review](https://github.com/CrispStrobe/brickwright/pull/2814)

The newer combined Uno model and nRF24L01+ candidate at bw-board
`8f0446c24129635667ffe560d8c825f9d428d96c` passed push CI and all five jobs
in its full qualification run. [Full qualification](https://github.com/CrispStrobe/bw-board/actions/runs/49714790180)

### DS1307 Uno bench

bw-board `901b186a` models the DS1307 module with a fitted 3 V backup
cell. Its tests cover clock halt, leap day, a coherent time read across
midnight, SRAM wrap and retention, and all four square-wave rates. The
Circuit Designer sidecar at `8a2ebc0d` exposes VCC, GND, SDA, SCL and SQW.
The exact native ACK Pascal and CrispBASIC examples printed `12:34:56`
and `12:34:57` after importing the Uno bench and simulating a previously
commissioned clock. Both supplier commits are local.
[Uno circuit](../examples/circuit/elegoo-uno-kit/ds1307-uno.json) · [DS1307 datasheet](https://www.analog.com/media/en/technical-documentation/data-sheets/ds1307.pdf)

### QMI8658C Uno bench

bw-board `1a283827` adds the QMI8658C module's polled I²C path with
scheduled acceleration, angular-rate and temperature samples. Its tests
check SA0 address selection, auto-increment, soft reset, and preservation
and release of the SyncSample data lock. The Circuit Designer part is in
`b1acf943`.

The exact native ACK Pascal and CrispBASIC images both reported the
acceleration X bytes `52 / 18` on `0x6A` and `0x6B`. The two images also
passed through the imported Uno circuit at `0x6A`. The model uses ideal
samples. SPI, FIFO, interrupts and the motion co-processor remain open.
[Uno circuit](../examples/circuit/elegoo-uno-kit/qmi8658c-uno.json) · [QMI8658C datasheet](https://www.qstcorp.com/upload/pdf/202210/13-52-27%20QMI8658C%20Datasheet%20Rev%20A%20%281%29.pdf)

### MFRC522 Uno bench

bw-board `e2e6fb54` models SPI register access, the FIFO, CRC-A and the
discovery and halt sequence for a synthetic Type A tag. It has a timed
quiet-field response. The Circuit Designer part is in `72939107`.
Board tests cover the three cascade levels of a ten-byte UID and a tag
leaving during the reply. The ACK Pascal and CrispBASIC Uno images each
printed UID `33 50 67 84` and SAK `8` once per presentation, including
after removal and a second presentation. Both also ran through the
imported circuit. Tag memory, authentication and IRQ signaling remain open.
[Uno circuit](../examples/circuit/elegoo-uno-kit/mfrc522-uno.json) · [MFRC522 datasheet](https://www.nxp.com/docs/en/data-sheet/MFRC522.pdf)

### Light and water Uno bench

bw-board branch `feat/uno-kit-board-models` at `2917a6d3` combines the water probe, MFRC522,
QMI8658C and DS1307 with the MAX7219 cascade and CI workflow fixes. The matching
Circuit Designer branch `feat/uno-kit-water-module` at `51daffcd` adds a water probe part,
its wetness slider and the MFRC522 tag-presence checkbox.

The water model approximates the module's analog response between its wired
supply and ground. Its 0–100% stimulus spans 0–4.2 V at a 5 V supply. Tests
also exercise a 3.3 V rail and power off.
[ELEGOO wiring lesson](https://wiki.elegoo.com/en/oshw-getting-started-%26-kits/watersensor-uno)

The ACK C, ACK Pascal, CrispBASIC and CrispLogo images all reported light and
water counts of 400 and 270 and estimates of 350 lx and 25 mm. Changing the
probe from 31.4% to 51.2% moved the water reading to 440 counts and 40 mm.
The [Uno replay tool](../tools/test-uno-kit-bw-board.mjs) accepts the
`calibration` fixture. The same images were also replayed headlessly after a
Circuit Designer import of the [wired bench](../examples/circuit/elegoo-uno-kit/calibration-uno.json).

### Installed-package baseline

The [Uno replay tool](../tools/test-uno-kit-bw-board.mjs) loads native
ATmega328P HEX into the installed bw-board package's AVR adapter and
connects the MCU pins to its own device models. This run used installed
bw-board af38f0f266724f9b13e557e9f12afa7bafdeb387 from the local Brickwright
integration checkout d6d6f89814. The app's committed lockfile and historical
gallery qualifications reference other engine revisions. These are headless
tests of the board engine and fixture netlists. Editor and gallery runs
require separate verification.

| Firmware | Wired outcome |
| --- | --- |
| Existing CrispBASIC LCD smoke | The parallel HD44780 model displays CrispLib on Uno and Pascal / BASIC. |
| Existing ACK C input smoke | The keypad model reports key 5 and its hold after each of two presses. A separate playback with the same image checked rotary position and the switch on the wired KY-040 model. |
| ACK EM BASIC LCD entry | The HD44780 model ends with ABCDE and 123 !, four-bit mode and viewport offset zero. |
| ACK EM BASIC keypad hold | The keypad model reports K 53 then H 53 twice, with a release between presses. This model takes one key at a time; the direct AVR8js test covers ghosting. |
| ACK EM BASIC encoder capture | The KY-040 model reports positions 2 then 1 and switch press and release. The board test uses 100 µs adapter slices during 200 µs quarter-steps. With one 30 ms slice per turn, the tested adapter reported switch events while missing movement. |
| ACK EM BASIC MAX7219 chain | The near matrix matches the expected last-row pixel and intensity. The far matrix remains in shutdown and has incorrect row data. A direct two-model pin test also reproduces the far-device failure without firmware. The standalone AVR8js firmware replay verifies 38 correct two-chip SPI frames. |
| Cowgol LCD, MAX7219, keypad and encoder | Same four outcomes as ACK EM BASIC on this engine revision. |

The rebuilt ACK EM BASIC HEX images used the existing pinned AVR staging.
Their SHA-256 values were:

- LCD entry: 7c3cace122f78ac93389b8b274b4090a3483c914171f331c09182360a301c3e2
- Keypad hold: d4e8b3012c0ec289ca410b64d5b5dccd78214480a675664512d140788520b529
- Encoder capture: f82830ad270d582aa1919a2940c76b0b3b3090b78f003fe1478b0d61fb41a411
- MAX7219 chain: 2d6f63ec9e6ac0c89d4003e72bc05d86e7b7e871f3fcb51918f37775f57c059c

The installed registry lacks the kit's exact DS1307, QMI8658C, MFRC522 and
exposed-trace water probe models.

## December 2026 Uno kit language routes

- **ACK EM BASIC.** The `891e676b8a97a133aae49a0d0fa030cb2c0bb7a4`
  `em_bem` frontend emitted EM22. The
  `133377403cb63bae6b4adc21b988fb3e95ce3311` AVR backend lowered it to
  native firmware with the kit's console startup and number reporting.
  The four builds used 20,932–27,720 bytes of flash and 178–292 bytes of
  static SRAM.
- **Cowgol.** Cgen at `c69bbcdffc776fb4924b1376be0db63954630ae0` emitted
  embedded-console C with a 512-byte arena. AVR GCC 9.5.0 linked all four
  images. They used 4,248–5,742 bytes of flash and 654–783 bytes of static
  SRAM, including the arena.
- **ACK C and CrispLogo ADC programs.** AVR8js `0.21.1-bw.1` supplied
  fixture codes 400 and 270 and both programs reported 350 lx and 25 mm.
  simavr 1.7 replayed the sound alarm's threshold/hysteresis and independent
  D3 comparator signal. ACK C flash was 16,126 bytes for calibration and
  18,786 for sound. CrispLogo at `dec2508e6e8c3096f70c847ed3d27351fb697e4a`
  and AVR GCC used 12,842 and 11,344 bytes respectively.

The eight ACK BASIC and Cowgol display/input images used the existing
AVR8js LCD, MAX7219, keypad and encoder waveform fixtures. The measured
images fit the stock bootloader layouts. Stack use and physical results
remain open. The ACK C calibration example sequences its calls and keeps
samples in memory to work around an observed ACK AVR value-clobber issue.
The ACK build also names the program object independently of provider
objects so the two `uno-kit-sound.c` files both reach the linker.
[Sources, build commands and sizes](../docs/uno-kit-native.md) · [Arduino AVR board definitions](https://github.com/arduino/ArduinoCore-avr/blob/1.8.6/boards.txt)

## December 2026 Uno kit encoder capture

The 16 MHz Uno/ATmega328P replays used native D10/D11 on PCINT0 and
D12 for the switch. The AVR8js `0.21.1-bw.1` conformance fixture drove
real pin changes at 200 µs intervals while AVR-GCC and ACK C firmware
performed foreground keypad work. It verified 1/2/4 transitions per detent,
both directions, reversal, switch debounce, ownership of the PCINT group
and return to polling. A pin change between the two position-byte loads
left the current read at 255 and moved the next read to 256.
[Fixture and replay](../tests/replay-uno-kit-encoder-irq.mjs)

The ACK C and Pascal demo images occupied 26,284 and 26,540 bytes.
The CrispBASIC and CrispLogo examples used 4,502 and 13,662 bytes of flash.
All four used the compiler pins recorded below and passed the demo replay.
The packaged Arduino AVR core 1.8.6 example used D2/D3 external
interrupts, counted both directions during foreground delays, and
ignored the short switch pulse on D4. Python tests exercised quadrature
counting and debounce with synthetic levels. The waveforms establish no
physical maximum edge rate, and the Pico still needs a wired replay.
[Native and Arduino wiring](../examples/circuit/elegoo-uno-kit/rotary-encoder.md)

## December 2026 Uno kit display controls

The integrated AVR8js `0.21.1-bw.1` runs used the ACK AVR backend at
`133377403cb63bae6b4adc21b988fb3e95ce3311` and EM22 frontend at
`891e676b8a97a133aae49a0d0fa030cb2c0bb7a4`. CrispBASIC
`8f63a58a884a20860b04a03007f701b7a1966034` and compact CrispLogo
`dec2508e6e8c3096f70c847ed3d27351fb697e4a` emitted C for avr-gcc 9.5.0.
[Build profiles](../docs/uno-kit-native.md)

| Program | What the replay checked | ACK C / Pascal image bytes | CrispBASIC / CrispLogo flash bytes |
| --- | --- | --- | --- |
| LCD1602 entry modes | Command nibbles, DDRAM address changes in both directions, autoscroll, Clear and Home | 24,818 / 25,562 | 3,516 / 14,690 |
| MAX7219 chain | 38 two-chip frames, farthest-first order, independent updates, NO-OP padding, invalid requests and LOAD release after an injected SPI timeout | 17,144 / 17,336 | 5,420 / 17,104 |

The shared SPI helper also passed the existing RFID UID and nRF24L01+
send/receive replays. The packaged Arduino examples used AVR core 1.8.6
and replayed 36 LCD command/data frames and 20 two-device matrix frames.
The Pico driver tests checked GPIO nibbles, entry-mode
state, targeted SPI frames and behavior after a failed transfer. Timing and
power on the physical Pico, Uno and Nano circuits remain unmeasured.
[LCD GPIO replay](../tools/test-uno-kit-gpio-avr.mjs) · [MAX7219 replay](../tests/replay-uno-kit-max7219-chain.mjs)

## December 2026 Uno kit EEPROM blocks and timed outputs

- **EEPROM.** AVR8js `0.21.1-bw.1` replayed the native C, ACK Pascal and
  CrispBASIC examples. It checked the end of the EEPROM, rejection before
  programming when the range or staged bytes were invalid, persistence
  across reboot, skipped programming on repeat writes, and the completed
  prefix on injected read and verification failures. The previous byte
  replay also passed in both languages. The packaged Arduino block example
  programmed three bytes on the first boot and zero on reboot.
  [EEPROM replay](../tests/replay-uno-kit-eeprom.mjs)
- **Timed outputs.** Simavr 1.7 replayed the native Pascal and CrispBASIC
  cooperative examples with overlapping buzzer and active-low relay
  actions, a Timer1 wrap, delayed polling, cancellation, and an injected
  Timer1 mode change. The original blocking signal replay also passed in
  both languages. The packaged Arduino example produced a 150 ms active
  beep, canceled the relay at 300 ms, and played a 250 ms note.
  [Signal replay](../tests/uno-kit-signals-native.c)

The native runs used CrispBASIC `572d0992947e64df237e06d0179c4506b76ea345`
with avr-gcc 9.5.0 or the ACK frontend and AVR backend revisions recorded
below. The replays check AVR pins, timer behavior and EEPROM controller
requests. Physical output and power-loss tests remain open.

## December 2026 Uno kit calibration and sound

The March 28, 2025 ELEGOO V2.0 archive wires the CdS cell above a 1 kΩ resistor
in lesson 3.4, the exposed-trace probe to one ADC channel in lesson 2.17, and
the four-pin electret module to A0 (AO) and D3 (DO) in lesson 2.19.
The [calibration example](../docs/circuit-api/analog-kit.md#estimate-light-in-lux-or-water-depth-in-millimeters)
places the water probe on A1 so both analog readings can run together.

- **Light and water.** AVR8js `0.21.1-bw.1` supplied 400 and 270 ADC counts
  on A0 and A1. Both native programs reported those counts and estimated
  350 lx and 25 mm from the fixture's three-point curves. The packaged
  Arduino sketch passed the same calibration replay. The default
  joystick and thermistor replay also passed. [ADC replay](../tools/test-uno-kit-analog-avr.mjs)
- **Sound.** Simavr 1.7 supplied four 16-sample windows on A0 and a separate
  logic input on D3. Both native programs reported quiet, start, hold and
  end through the 64/16-count thresholds. DO stayed low for the first two
  windows and high for the last two. [Sound replay](../tests/uno-kit-sound-native.c)

The native runs used CrispBASIC `572d0992947e64df237e06d0179c4506b76ea345`
with avr-gcc 9.5.0, or the ACK frontend and AVR backend revisions recorded
below. The fixtures verify conversion and event behavior. On the bench,
measure reference lux and depth and select thresholds for the actual module.

## December 2026 Uno kit RGB, PIR and SG90

The [Uno kit guide](../docs/uno-kit-native.md) has the example sources and
build commands. The native RGB and PIR runs used CrispBASIC
`572d0992947e64df237e06d0179c4506b76ea345` with avr-gcc 9.5.0, or the ACK
EM22 frontend from the Darwin x86-64 SDK at
`891e676b8a97a133aae49a0d0fa030cb2c0bb7a4` and the AVR backend, EM22 target
descriptor and linker/HEX tools at `133377403cb63bae6b4adc21b988fb3e95ce3311`.

- **RGB LED.** AVR8js `0.21.1-bw.1` replayed both native languages and both
  polarities at about 490 Hz. At full brightness, D6/D5/D3 showed 24.7–25.6%,
  49.5–50.9%, and 100% logical duty. All three channels went inactive after
  the half-brightness step. The Arduino cathode sketch also passed, with
  D6/D5 at about 977 Hz and D3 at 490 Hz.
- **PIR.** The `simavr` 1.7 fixture drove D7 through transitions during a
  one-second warm-up, held the first trusted level high and checked
  end/start/end via UART after warm-up. Portable C tests cover the
  60-second default boundary and elapsed-clock wrap.
- **Arduino SG90.** Arduino AVR core 1.8.6 and Servo 1.2.2 produced the
  20 ms frames checked by the [replay](../tests/replay-arduino-uno-servo.mjs).
  The fixture checked 1000/1253/1477/1500/1669 µs commands, invalid input,
  detach during a high pulse and reattach on D8 after D9 went inactive.
- **Native SG90.** The AVR8js replay ran C, Pascal and CrispBASIC on D9 and
  D10. Each produced 20.000 ms frames with 1500, 1300 and 1700 µs pulses, then
  stopped low and restored the Timer1 counter mode and prescale. Timer2
  remained available. [Native servo replay](../tests/replay-uno-kit-servo.mjs)

## Hosted Uno matrix

On 6 December 2026, the wired Uno host route passed three five-device batches in ACK EM BASIC, CrispBASIC, CrispLogo, Cowgol and ACK Pascal. The compiled consumers used the ACK EM44 Circuit host with scoped access to `/dev/bw-circuit`. CrispBASIC used the restricted BBC BASIC Wasm interpreter. The first 25 device/language checks and 16 additional Chromium checks ran at bw-board `b63701e5`, bw-circuit-ui `72173f3` and CrispBASIC simulation ABI 3. The next 25 combinations ran at simulation ABI 4 with the MCP3008 timing fix in bw-board `a334bedb`. The two-batch Chromium run passed 76 checks. The final replay exercised 75 device/language combinations, 45 Stop cases, five missing-pull-up cases and one ACK instruction limit. [Runnable examples and ABI requirements](../docs/circuit-api-examples.md)

| Device | Observed behavior |
| --- | --- |
| GPIO, PWM, L293D | Bounce and button readback, LED current, PWM period and duty extremes, signed shaft motion, coast, brake and disable-before-direction |
| PCF8574, HD44780 | Address straps, released input and driven output, NACK and stuck bus, LCD initialization and addressed text |
| DS3231, MCP4725, AT24C02 | Atomic clock snapshot and leap day, signed temperature and oscillator-stop flag, DAC register round trip and voltage, EEPROM page edges and write protection |
| MAX7219, MCP3008 | SPI mode 0, eight matrix rows, scan limit and display test, measured ADC divider, full-scale and differential codes |
| BH1750, AS5600, SSD1306 | ADDR high and 40,000 lx, 270° with magnet status, framebuffer page and address boundaries |
| BMP280, servo | SDO high, chip ID and trim reads, −12.50 °C and 98,760 Pa, cache invalidation on NACK, 1–2 ms high pulses in 20 ms frames and measured shaft movement |

## Native board benches

The five consumers listed above produced firmware for the following profiles. The linked guides identify the exact device, source and replay conditions for each bench.

| Board | Bench evidence |
| --- | --- |
| Uno R3 and classic Nano | Wired native L293D forward/reverse, coast and brake, and release within 8.23 ms of Timer 1 stopping. Mixed-bus firmware used explicit chip selects, checked ADC failure with MISO disconnected, and exercised I²C recovery. Both boards also have 5 V peripheral and 3.3 V sensor fixtures. [ACK motor probe](https://github.com/CrispStrobe/ack/tree/5f3747592/plat/atmega328p#wired-l293d-motor-probe) · [Mixed bus](../docs/atmega328p-spi-sensors.md) · [5 V I²C](../docs/atmega328p-i2c-peripherals.md) · [Sensors](../docs/atmega328p-sensor-snapshots.md) |
| Pico RP2040 | GPIO, debounce, PWM and L293D, 5 V I²C, mode-0 SPI, BMP280 fixed-point compensation and servo. The five 3.3 V sensors passed two cold boots in each language, including acquisition timing, NACK and repeated START. [GPIO](../docs/pico-gpio-motor.md) · [I²C](../docs/pico-i2c.md) · [SPI](../docs/pico-spi-sensors.md) · [BMP280 and servo](../docs/pico-bmp-servo.md) · [Sensors](../docs/i2c-sensor-snapshots.md) |
| 6502 and 65C02 | 1 MHz W65C22, Eater $6000 for CrispBASIC, CrispLogo and Cowgol, G-Pascal $7FF0 for ACK EM BASIC and ACK Pascal. The GPIO and L293D fixture releases on Timer 1 faults. The I²C and SPI replays exercise the VEML7700 clock-rate and MCP3008 conversion-time limits. [GPIO](../docs/w65c22-gpio-motor.md) · [I²C](../docs/w65c22-i2c.md) · [SPI](../docs/w65c22-spi-sensors.md) |
| STM32F030F4 and STM32G030C6 | F030 GPIOA and TIM14 for GPIO, motor, servo, and mixed SPI/I²C. G030 uses its own GPIO map and 16 MHz reset clock. Both covered five level-shifted 5 V I²C peripherals and the five 3.3 V sensor snapshots on PA0/PA1. [F030 GPIO](../docs/stm32f030-gpio-motor.md) · [F030 mixed bus](../docs/stm32f030-spi-sensors.md) · [G030](../docs/stm32g030-circuit.md) · [I²C](../docs/stm32-i2c-peripherals.md) · [Sensors](../docs/i2c-sensor-snapshots.md#native-stm32-sensor-firmware) |
| micro:bit V2 / nRF52833 | GPIO and motor, raw snapshots, 5 V I²C and mixed SPI/I²C. The TIMER1 correction restored the TCS34725's requested 180 ms wait after an earlier 45.01 ms result. The bridge sampled GPIO direction and latch together on the I²C nets. Ten cold boots and twenty injected sensor faults passed. VEML7700 periods measured 13.5–14.5 µs and the SGP30 wait measured 25.015 ms. [GPIO](../docs/microbit-v2-circuit.md) · [Sensors](../docs/microbit-v2-sensor-snapshots.md) · [5 V I²C](../docs/microbit-v2-i2c-peripherals.md) · [Mixed bus](../docs/microbit-v2-spi-sensors.md) |
| Z80 / CP/M | 7.3728 MHz latch fixture. The $40 output latch and $41 input buffer run GPIO/SPI/I²C. Timed VEML7700 periods measured 27.3–46.4 µs, versus roughly 0.9 ms with generic GPIO callbacks. The SGP30 command-to-read interval was 25.631 ms. The 5 V fixture covered held and released wires, LCD text, expander LED current, DAC voltage and EEPROM write protection. [Mixed bus](../docs/z80-spi-sensors.md) · [Sensors](../docs/z80-sensor-snapshots.md) · [5 V I²C](../docs/z80-i2c-peripherals.md) |
| STC89C52RC | Turbo51 SFR and Timer 0 pilot, followed by five-language native GPIO and L293D replay. The bench measured readback, LED current, signed shaft motion, bridge enable ordering, and release on power removal. [Pilot](../docs/stc89-button-led.md) · [Five-language guide](../docs/stc89-circuit.md) |

micro:bit release receipts pin [LabWired Wasm 8a051879](https://github.com/CrispStrobe/bw-board/releases/tag/labwired-wasm-8a051879), the [sensor engine check](https://github.com/CrispStrobe/bw-board/actions/runs/49015803146), the [Brickwright pin](https://github.com/CrispStrobe/brickwright/commit/6598eb9db643d6d12d286069b63a545b76bd43fe) and the [later SDA recovery check](https://github.com/CrispStrobe/bw-board/actions/runs/49034505654). The two Z80 gallery rounds use [sensor cards](https://github.com/CrispStrobe/brickwright/commit/beb1cf35) and [5 V peripheral cards](https://github.com/CrispStrobe/brickwright/commit/1cbc6ec3a2e77d74a342ea2af184b16de9a935bd).

## Recording a device route

- Record the device variant and model revision, its pin map and rails, and the callable API with units and bounds. Record board profile, language, image, compiler, provider and replay revisions. Label the observation as hosted Circuit, native firmware simulation or physical measurement.
- Run the authored program on a saved, wired Circuit through its real runtime for hosted qualification. Check device state, error cases and Stop cleanup in disconnected Chromium. Native qualification checks pin and bus behavior on a CPU-backed fixture. Physical qualification includes a named board and matching wired parts plus independently observed measurements.
- Keep register encoding, compensation and debounce host-independent. The board provider supplies pin capabilities, ownership, monotonic timing, buses and capture. Use bounded caller-owned state, explicit error status and split byte/word results when EM22 or compact Logo cannot hold the full quantity. Execute stateful requests once when returning multiple fields.
- For I²C, record pull-ups, open-drain readback, ACK/NACK, repeated START, bounded clock stretch and recovery. For SPI, measure the chip select, mode, bit order and multi-byte framing. On timed capture and output, test pause or cancellation, reset and timeouts with observed edges. Record ROM, RAM and stack costs for compact profiles.
- Derive expected frames and timing independently from the chip reference and distinguish module wiring from the chip spec. Relevant references include [NXP I²C UM10204](https://www.nxp.com/docs/en/user-guide/UM10204.pdf), [TI PCF8574](https://www.ti.com/lit/ds/symlink/pcf8574.pdf), [ADI DS3231](https://www.analog.com/en/products/ds3231.html), [ADI TMP36](https://www.analog.com/en/products/tmp36.html), [AT24C01C/02C](https://ww1.microchip.com/downloads/en/DeviceDoc/AT24C01C-AT24C02C-I2C-Compatible-Two-Wire-Serial-EEPROM-1Kbit-2Kbit-20006111A.pdf), [Microchip MCP3008](https://www.microchip.com/en-us/product/mcp3008) and [Bosch BMP280 revision 1.26](https://www.bosch-sensortec.com/media/boschsensortec/downloads/datasheets/bst-bmp280-ds001.pdf).

## Editor inventory snapshot

On 6 December 2026, Brickwright `910290648` pinned bw-circuit-ui `72173f3` and bw-board `b63701e5`. The sidebar had 191 entries, 154 distinct literal kinds and 18 categories. The engine reported 304 registered kinds and 31 further built-ins. The sidebar counts include placement aids and variants. The engine includes internal stages and kinds reachable through examples, imports or direct netlists. At that date, the standalone editor exercised bw-board `da447ee8` and the engine head was `e3ecbb82`. Use a matching package pair and check placement, behavior, visible readout and language execution for the exact part you are qualifying. [Sidebar snapshot](https://github.com/CrispStrobe/bw-circuit-ui/blob/72173f3/src/components/PartPalette.jsx) · [Alias and coverage test](https://github.com/CrispStrobe/bw-circuit-ui/blob/72173f3/test/palette-engine-coverage.test.js) · [Engine census](https://github.com/CrispStrobe/bw-board/blob/b63701e5/DEVICE-CENSUS.md)

## ELEGOO LCD1602A entry-mode replay

The packaged `KitLCDEntry` sketch compiled for Arduino AVR Boards 1.8.6
on Uno R3 and the ATmega328P classic Nano profile. Each image used 4,454
bytes of flash and 341 bytes of static RAM.
AVR8js 0.21.0 traced 36 command/data frames on RS D12, E D11 and D4–D7
on Uno D5–D2. The trace covered decrement and increment, autoscroll on
and off, forward CGRAM writes while the selected display direction was
right-to-left, and restoring direction after the hardware clear command.
This replay verifies the board's output signals. Physical module readout
remains open. [Kit wiring](../examples/circuit/elegoo-uno-kit/README.md) ·
[HD44780 behavior](https://www.liquidcrystaltechnologies.com/PDF/hd44780.pdf#page=26)

```sh
node tests/replay-arduino-uno-lcd-entry.mjs /path/to/avr8js /path/to/KitLCDEntry.ino.hex
```

## ELEGOO MAX7219 two-panel replay

`KitMatrixChain` compiled from the installable ZIP for Arduino AVR Boards
1.8.6 on Uno R3 and the ATmega328P classic Nano profile. Each image used
4,032 bytes of flash and 355 bytes of static RAM. AVR8js 0.21.0 traced
20 LOAD pulses, each with 32 rising clock edges. Initialization wrote
the same register to both panels. Individual row, pixel, brightness and
sleep operations shifted the farthest word first and a no-op to the
untargeted panel. The near and far row patterns were distinct. The sketch
reported completion on UART. A physical chain remains to be measured.
[Kit wiring](../examples/circuit/elegoo-uno-kit/README.md) ·
[MAX7219 serial and no-op behavior](https://www.analog.com/media/en/technical-documentation/data-sheets/MAX7219-MAX7221.pdf#page=10)

```sh
node tests/replay-arduino-uno-max7219-chain.mjs /path/to/avr8js /path/to/KitMatrixChain.ino.hex
```
