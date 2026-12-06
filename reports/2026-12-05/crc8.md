# CRC-8/SMBUS qualification, 5 December 2026

All nine catalog consumers executed the [streaming CRC-8 API](../../docs/crc8.md). The [nine receipts](crc8-consumers.jsonl) identify the C source, language fixture, replay program and qualification inputs by SHA-256. They cover this module. The four supplier workflows also run the earlier modules before checking their respective catalog columns.

## Execution

| Consumer | Executed on this integration |
| --- | --- |
| C | Strict C89, C99 and C11, each running a direct call and a ten-module application. All 65,536 state/octet pairs matched polynomial long division. The freestanding host object had no undefined symbols. |
| Pascal | The standalone Pascal implementation and the Pascal call into C each matched every one of the 65,536 expected transitions on both EM22 and EM44. Both passed the shared vectors on all seven ACK guest routes. Standalone, mixed and all-C-backed composed applications ran on the same seven routes. |
| Modula-2 and ACK BASIC | Each ran the 24 shared vectors, a streaming check string and its ten-module application on native EM22/EM44, Wasm EM22/EM44, Linux i386, CP/M-80 and DOS 8086. Omitting the provider produced the expected unresolved symbol on EM22 and CP/M. |
| Cowgol | The fixture and ten-module program ran through native Cgen, application Wasm, EM22/EM44 in both interpreters, Linux i386, CP/M-80 and DOS 8086. The link controls required the C symbol. |
| CrispBASIC and CrispLogo | Each ran the standalone vectors and ten-module program in its native interpreter, host C99 and C89 builds, Node/WASI, ACK EM22, EM44, Linux i386, CP/M-80 and its offline browser interpreter. The composed call used a byte from Base64. |
| Brickwright JavaScript and Python | Both the supplier-built and the installed SDK passed 40 fresh, offline Chromium workers each, covering ten modules, two languages and two passes. CRC-8 tests included all 24 shared vectors, wide integers, type errors, Base64-decoded bytes, the check string and zero residue. |

The standalone browser provider contains 289 Wasm bytes and imports no functions or memory. Its initial linear memory is zero pages. Both installed SDK copies matched a fresh Emscripten 4.0.23 build of 36,168 bytes, SHA-256 `8283d59f652edeba8008ae8b4ef78cf45334b18978286b9de1baa8b94157afc8`. The [worker guide](../../docs/brickwright.md) describes those measurements.

## Linked size and stack

Sizes below are complete, executed direct C applications. Offering an unused archive left each image byte-for-byte identical to its baseline. Native and Wasm EM interpreters used the same respective images. Stack figures measure the whole direct-call test program on the paths it exercised.

| Target | Baseline and unused archive | CRC-8 linked | Image increase | Baseline → called stack |
| --- | ---: | ---: | ---: | ---: |
| EM22 | 1,587 B | 1,667 B | 80 B | 55 → 69 B |
| EM44 | 1,811 B | 1,895 B | 84 B | 99 → 127 B |
| CP/M-80 | 5,356 B | 5,517 B | 161 B | 20 → 38 B |
| Linux i386 | 3,846 B | 3,997 B | 151 B | — |
| DOS 8086 | 2,934 B | 3,036 B | 102 B | — |

The stack probes use the EM interpreter's stack limit and the CP/M emulator's instruction trace. Frontend runtime stacks and physical SMBus transfers are outside these measurements.

## Downstream revisions and replay

| Installed consumer | Revision | Pull request |
| --- | --- | --- |
| CrispBASIC | `a8c6785da24de87d24ff2036962b38b6de5cefa1` | [#105](https://github.com/CrispStrobe/crispbasic/pull/105) |
| CrispLogo | `365f0ce7214b425a18449a93962dd8ef75e57348` | [#49](https://github.com/CrispStrobe/CrispLogo/pull/49) |
| Brickwright | `f3d2082dd3290ff2fc1caa35c31a5a72706d27f0` | [#2317](https://github.com/CrispStrobe/brickwright/pull/2317) |

The supplier branch builds on the strict Base64 decoder in [#10](https://github.com/CrispStrobe/CrispLib/pull/10). The [encoder](https://github.com/CrispStrobe/CrispLib/pull/11) is a sibling branch. The ten-module count in this report refers to the decoder baseline plus CRC-8.

```sh
python3 tools/test-crc8-core.py
python3 tools/generate-ack-bindings.py --check
python3 tools/test-crc8-pascal-domain.py --ack "$ACKDIR" --target em22 --target em44
python3 tools/test-crc8-ack.py --ack "$ACKDIR" --target em22 --target em44
python3 tools/test-crc8-cowgol.py cgen --cowgol "$COWGOL_SDK"
python3 tools/measure-crc8-ack.py --target em22 --target em44 --target cpm
python3 tools/measure-crc8-stack.py --target em22 --target em44 --target cpm
```

Use the [ACK workflow](../../.github/workflows/ack.yml) for the pinned compiler, emulator setup and full guest list. The [Cowgol workflow](../../.github/workflows/cowgol.yml), [frontend workflow](../../.github/workflows/basic-logo.yml) and [worker workflow](../../.github/workflows/crc16.yml) supply the remaining checkout pins, compiler flags, package verification and launch commands.
