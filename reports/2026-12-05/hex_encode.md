# Lowercase hexadecimal encoder qualification

The new encoder ran through all nine SDK consumer APIs. Each frontend also ran a program that fed its emitted hexadecimal digits to the existing decoder and checked or used the recovered bytes. The tests cover leading zeros, lowercase digits, embedded NUL, high bytes, capacity errors and bounded writes. [Public API](../../docs/hex_encode.md) · [12 shared vectors](../../tests/vectors/hex_encode.tsv)

## What ran

| Consumer | Executed result |
| --- | --- |
| C | Clang C89, C99 and C11 each ran the direct API and the eleven-module program. The host oracle compared all 256 single bytes and 65,536 two-byte inputs to Python’s `bytes.hex()`. The test checks 1,001 buffer placements, including both directions of partial overlap, adjacency, identical starts and overlap restricted to unused capacity. The freestanding object has no undefined symbols. |
| Pascal | Independent classical Pascal and Pascal calling the C provider passed all shared cases and all 256 single-byte encodings on seven ACK runners. The composed application ran with nine standalone Pascal modules, then with eleven C-backed and mixed modules. |
| Modula-2 and ACK BASIC | Both passed the shared vectors, negative controls and the eleven-module program on the same seven runners. The BASIC binding also checked integer-to-octet conversion and overlapping array segments. Removing the C provider produced the expected link failure on EM22 and CP/M. |
| Cowgol | The direct binding and eleven-module program passed on nine routes. These comprise native Cgen with alignment checking, application Wasm under Node, and the seven ACK runners. Encoding 258 bytes produced 516 lowercase digits and preserved the following guard byte. |
| CrispBASIC | Fourteen standalone programs and one composition passed on eight routes comprising the native interpreter, generated C99 and C89, Node/WASI, EM22, EM44, Linux i386 and CP/M-80. All 15 also ran through the packaged Chromium interpreter for a total of 135 program runs. |
| CrispLogo | The same 15 programs passed on the eight routes and in the packaged Chromium interpreter. Chromium also checked a nonnumeric Logo argument. The provider-enabled native test suite passed all 85 tests, including built-in help and session reset. |
| Brickwright JavaScript and Python | The installed eleven-module SDK ran in 44 fresh offline Chromium workers across both consoles. The encoder cases in both languages checked every byte value, the largest accepted input, the first rejected length, type errors, preserved input and decoder round trips. All 21 downstream console and execution-session tests passed. |

The seven ACK runners were native EM22 and EM44, Wasm-hosted EM22 and EM44, Linux i386, CP/M-80 and DOS86. The C host test exercises full-size 16-bit-count buffers in a separate build of the same provider. With a 65,535-byte capacity it encodes 32,767 bytes in place, checks all 65,534 digits and the two trailing guard bytes, then verifies that an input of 32,768 bytes leaves the entire destination intact. A separate real EM22 application uses a 32,768-byte input and a one-byte destination to check failure at both lengths. The host provides the space needed to test successful full-size expansion. The two Brickwright consoles also exercised the full-size successful case with their actual provider.

## Pascal-P5 1.4

The standalone Pascal sources also compiled and ran on 32-bit Pascal-P5 using its pinned EM44 compiler and interpreter. Native execution and disconnected Chromium produced byte-identical P-code and matching output for both programs. The first checks all 12 shared vectors, all 256 single bytes, in-place expansion, invalid bounds and preserved suffixes. The second encodes three bytes after retrying a short buffer, checks the literal `00ff80` and passes the characters to the standalone Pascal decoder. It returns `0 255 128`.

| P5 program | P-code bytes | SHA-256 |
| --- | ---: | --- |
| Shared vectors and single-byte sweep | 19,009 | `d5cabf1203be4f66774cb77a96d153e654387de17db241e26353ce5597aed2fd` |
| Standalone encoder and decoder | 8,865 | `76da0489865a426c802c4c115e3c142f489fdb66f9109f27b395c7e95c0d6392` |

Use the [pinned Brickwright P5 tools](https://github.com/CrispStrobe/brickwright/tree/c5ab3e276673a3dd2cf96f874de5ff9983777778/services/pascal-variants/p5) to prepare the P5 images, ACK Wasm runtime and native reference report. The [supplier replay](../../tools/test-hex_encode-p5.py) checks the compiler/interpreter hashes and creates extra cases for the existing browser verifier.

```sh
python3 tools/test-hex_encode-p5.py --p5-tools "$P5TOOLS" --ackdir "$ACKDIR" \
  --images "$P5IMAGES" --browser-cases "$TMPDIR/hex-p5-cases.json"
node "$P5TOOLS/verify-browser.mjs" "$P5IMAGES" "$ACKWASM" \
  "$P5_NATIVE_REFERENCE" "$TMPDIR/hex-p5-cases.json"
```

## Direct C resource measurements

| Guest | Baseline image | Linked image | Added bytes | Application stack, baseline → called |
| --- | ---: | ---: | ---: | --- |
| EM22 | 1,613 | 1,915 | 302 | 55 → 91 bytes |
| EM44 | 1,887 | 2,199 | 312 | 99 → 167 bytes |
| Linux i386 | 3,934 | 4,336 | 402 | |
| CP/M-80 | 5,391 | 5,892 | 501 | 22 → 50 bytes |
| DOS86 | 2,954 | 3,270 | 316 | |

The unused encoder archive reproduced the baseline image byte for byte on every ACK runner. Putting the encoder and decoder together in one archive also reproduced both the encoder-only and decoder-only images. The stack probe keeps its data buffer in static storage and exercises short capacity, partial overlap and successful in-place expansion. Its numbers describe the direct caller on those paths. [Archive probe](../../tools/measure-hex_encode-ack.py) · [Stack probe](../../tools/measure-hex_encode-stack.py)

## Installed revisions

| Repository | PR | Reproducible input |
| --- | --- | --- |
| CrispLib | [#20](https://github.com/CrispStrobe/CrispLib/pull/20) | [C89 provider checkpoint](https://github.com/CrispStrobe/CrispLib/commit/58381292b7f2652619710406fb2aacf634e4e95c) and [worker and staged frontend sources](https://github.com/CrispStrobe/CrispLib/commit/fa315a87b0fbc9b9bf22ec019b73e8a5fa84a62f) |
| CrispBASIC | [#109](https://github.com/CrispStrobe/crispbasic/pull/109) | [25fc6dbe](https://github.com/CrispStrobe/crispbasic/commit/25fc6dbebdd6c78240d31d2f364113552facbc7b) |
| CrispLogo | [#60](https://github.com/CrispStrobe/CrispLogo/pull/60) | [c0ffb947](https://github.com/CrispStrobe/CrispLogo/commit/c0ffb947414f2701abafeccce66336aec025c894) |
| Brickwright | [#2356](https://github.com/CrispStrobe/brickwright/pull/2356) | [3d507062](https://github.com/CrispStrobe/brickwright/commit/3d5070623d31d55ce03739fb3ab46cfadffbad9c) |

The two installed Brickwright SDK files matched a fresh Emscripten SDK 4.0.23 build. Both have SHA-256 `8499ce2f7ca9b99dfb87a50e767b29bc4ec955f1918e46f56b1f934fc836c720`.

## Reproduction

```sh
CC=clang python3 tools/test-hex_encode-core.py
python3 tools/generate-ack-bindings.py --check
python3 tools/check-catalog.py --require-all \
  --evidence reports/2026-12-05/hex-encode-eleven-modules.jsonl
```

The [99 catalog records](hex-encode-eleven-modules.jsonl) cover eleven modules and nine consumers. All nine hexadecimal encoder records come from current runs. The assembled catalog reuses earlier successful records only when their recorded inputs still match. Changes to shared ACK declarations and composition fixtures triggered new executions of the affected prior modules. The CI workflows require fresh execution records in each job. [ACK](../../.github/workflows/ack.yml) · [Cowgol](../../.github/workflows/cowgol.yml) · [BASIC and Logo](../../.github/workflows/basic-logo.yml) · [C and Brickwright](../../.github/workflows/crc16.yml)

### Updated installed Logo CI pin

The original execution results above retain their original source pins. After CrispLogo reconciled the merged Q8.8 module, the installed hexadecimal qualification now checks out [4a4659f4](https://github.com/CrispStrobe/CrispLogo/commit/4a4659f4fe8836b417ede8feab867022baed8f33). The separate `bindings/logo/hex_encode-installed-frontend.patch` records the encoder changes against the intervening Q8.8 base for the reverse-apply check; the original patch remains unchanged. The BASIC and Logo workflow reruns the installed native, compiled and Chromium encoder qualification on this new pin. Its results are pending.

### Reconciled installed frontend CI pins (5 December 2026)

The hosted replay now uses Logo [58ce12f5](https://github.com/CrispStrobe/CrispLogo/commit/58ce12f58794151483958e7f4d88c48e07a02ab0) and Brickwright [3446f3c0](https://github.com/CrispStrobe/brickwright/commit/3446f3c0b62a0943ecee5b7295a8ab8a289d6e07). The installed Logo patch was regenerated from the current PR diff; all eleven source-file patches reproduced the exact head files from the corresponding main snapshot. The original qualification patch and evidence remain unchanged. The Brickwright merge checkpoint incorporates unrelated Bluetooth and KIM-1 changes from main; both worker mirrors, the console regression, and the SDK documentation have identical blob hashes to the previously qualified worker revision. The hosted supplier qualification of the new pins remains pending; these static comparisons are not a substitute for runtime replay.

### Reconciliation with the merged sort integration (5 December 2026)

Brickwright's current installed qualification pin is [b1bbc4a1](https://github.com/CrispStrobe/brickwright/commit/b1bbc4a1c0c336172651f3160d4561854c0427c3). The checkpoint includes the current main tree, retains the previously qualified worker bundles byte for byte, and preserves the intervening signed 16-bit sort code, embedded Wasm bytes, documentation and console test. The encoder console test is retained alongside the sort test. Both worker mirrors have identical blob hashes. The C and Brickwright workflow now replays this checkout; its runtime results are pending.
