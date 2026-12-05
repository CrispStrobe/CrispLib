# CrispLib history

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

The [original design and candidate surveys](https://github.com/CrispStrobe/CrispLib/blob/1e49185ba2e6a08053ace94a3a82daccec778f0f/PLAN.md) preserve the architectural rationale, library shortlist and earlier handoffs. Open work is in [PLAN.md](PLAN.md).
