# Packed BCD qualification, 5 December 2026

The packed BCD decoder passed through C, Pascal, Modula-2, ACK BASIC, Cowgol, CrispBASIC, CrispLogo and both Brickwright console languages. Each byte in `0x00..0xFF` was tested. Exactly 100 encodings returned a decimal value, and the other 156 returned −1. The clock example decoded `0x23` and `0x59` to 1,439 minutes. [Contract and language calls](../../docs/bcd_decode.md) · [Supplier PR #27](https://github.com/CrispStrobe/CrispLib/pull/27)

## Catalog

The [snapshot](bcd_decode-eleven-modules.jsonl) contains 99 distinct pairs across eleven modules and nine consumers. This run produced 69 fresh records. C, Pascal, Modula-2, ACK BASIC and both Brickwright consoles each replayed all eleven modules. Cowgol, CrispBASIC and CrispLogo each replayed the new module. Their 30 earlier records matched the current files and came from the [preceding snapshot](base64_encode-ten-modules.jsonl).

A temporary copy rejected the old evidence after independent changes to a shared vector, the ACK adapter, the BASIC numeric adapter and the Skulpt binding. The [qualification inventory](../../abi/qualification/crisp.bcd_decode.json) fingerprints the module's local inputs. The CI workflows pin the frontend revisions separately.

## Installed frontends

| Frontend | Tested implementation | Downstream PR |
| --- | --- | --- |
| CrispBASIC | [ba882eb](https://github.com/CrispStrobe/crispbasic/commit/ba882eb3f16bb72ba649b6f542f0ac56c8a6eb6a) | [#125](https://github.com/CrispStrobe/crispbasic/pull/125) |
| CrispLogo | [324b571](https://github.com/CrispStrobe/CrispLogo/commit/324b571c640deb371fc5082ccd2b44c66a297ff8) | [#79](https://github.com/CrispStrobe/CrispLogo/pull/79) |
| Brickwright | [4b12828](https://github.com/CrispStrobe/brickwright/commit/4b12828e93f0de13a88826b1c57919421ae67a82) | [#2407](https://github.com/CrispStrobe/brickwright/pull/2407) |

The BASIC and Logo PRs pin the [supplier compiler and interpreter fixtures](https://github.com/CrispStrobe/CrispLib/tree/504dbbd69b1f0a4dc94400414e5323ede0fb11c8). Brickwright pins the [source that generated its SDK](https://github.com/CrispStrobe/CrispLib/tree/2bdbe4353e5dfaf697e3d3a36177d404c5c840b8). The table identifies the implementation commits exercised by supplier CI, so subsequent consumer CI and documentation changes can use those sources without a circular dependency.

## Executed routes

| Caller | Execution and negative controls |
| --- | --- |
| C | Strict C89, C99 and C11 each ran the individual caller and a composition with range sort. The host oracle constructed all valid bytes from decimal strings and checked every signed 16-bit input. The C caller and sort composition also ran on the seven ACK routes below. |
| ACK Pascal, Modula-2 and BASIC | Standalone and C-backed Pascal, Modula-2 and BASIC ran the 25 shared vectors, the entire byte domain and the clock example on native EM22/EM44, Wasm-hosted EM22/EM44, Linux i386, CP/M-80 and DOS 8086. ACK BASIC also reused the input variable for the output. The link-negative tests omitted the provider on EM22 and CP/M-80. Separate composed programs passed in each language. |
| Cowgol | Cgen, application Wasm and all seven ACK routes ran both the decoder and a composition with the existing PRNG. EM22 checked 32-bit inputs before narrowing them to the provider's 16-bit argument. |
| CrispBASIC | Native BBCSDL, C99, compact C89, WASI, EM22/EM44, Linux i386, CP/M-80 and the packaged browser interpreter passed. The rich calls checked fractional and wide inputs, and the interpreter exercised its string error handler. |
| CrispLogo | The interpreter, generated C99/C89, standalone JavaScript, WASI, four compact ACK targets and the packaged browser interpreter passed. The browser compiler exported the clock program as JavaScript. Two disconnected loads printed `1439` with zero network requests. A subsequent failed edit preserved that download. |
| Brickwright JavaScript and Python | The separately built SDK and the two installed SDK copies each went through the real Code-tab worker flow. Each test mode ran 44 fresh Chromium workers across eleven modules. The BCD fixtures checked all bytes, wide integers and dynamically typed invalid arguments. |
| Pascal-P5 | The standalone source compiled and ran in native EM44 and disconnected Chromium. Four programs matched both expected output and native P-code hashes on the browser host. Editing the minutes byte from `0x59` to `0x00` changed the output from 1,439 to 1,380. |

### Pascal-P5 outputs

| Program | P-code bytes | SHA-256 on both hosts |
| --- | ---: | --- |
| Shared vectors and two wide integers | 5,181 | `6e7c973e9d055fd25c2dfead936e6460c451ff0ac02b461c14b7493997e8edca` |
| All 256 bytes | 2,696 | `f7b6fd84c82f8abc46532ec68b458637848d13ca2027ffb13d4d43d51ad7ebea` |
| Clock, 23:59 | 1,082 | `2180fae7b1eb21cd947636dd85168b2842a85664e3d79f7bf705a993d334f876` |
| Edited clock, 23:00 | 1,081 | `87c91e014a01743916964cc8d1b353077db91ab9f77171ec48497a0cf544db8e` |

## Target costs

The [archive test](../../tools/measure-bcd_decode-ack.py) links the same C caller three ways. In every case the baseline and the image linked with an unused archive were byte-identical. The final column uses the separate [stack probe](../../tests/bcd_decode-ack/workspace.c) and gives its whole-application peak above baseline.

| Target | Baseline bytes | Called bytes | Image growth | Measured stack growth |
| --- | ---: | ---: | ---: | --- |
| EM22 | 1,645 | 1,745 | 100 B | 8 B (55 → 63) |
| EM44 | 1,887 | 1,991 | 104 B | 16 B (99 → 115) |
| CP/M-80 | 5,582 | 5,740 | 158 B | 16 B (20 → 36) |
| Linux i386 | 3,938 | 4,112 | 174 B | Unmeasured |
| DOS 8086 | 3,022 | 3,140 | 118 B | Unmeasured |

Wasm-hosted EM22 and EM44 reproduced the corresponding native EM image sizes. In Brickwright the freestanding decoder payload was 264 bytes, with zero imports and zero initial linear-memory pages. The complete SDK grew from 37,444 to 39,005 bytes relative to a build of the ten-module supplier baseline. All ten earlier Wasm payloads matched byte for byte. Both installed SDK files had SHA-256 `4bdd6214e93efd7e2d2b06034a31ae73bd8ea34a26f804a6f17f2ddc22f8083b`.

## Reproduce

From the supplier root, the first command runs the host oracle. The second checks every archived record against this checkout.

```sh
python3 tools/test-bcd_decode-core.py
python3 tools/check-catalog.py --require-all --evidence reports/2026-12-05/bcd_decode-eleven-modules.jsonl
python3 tools/generate-ack-bindings.py --check
```

The [ACK](../../.github/workflows/ack.yml), [Cowgol](../../.github/workflows/cowgol.yml), [BASIC and Logo](../../.github/workflows/basic-logo.yml) and [Brickwright](../../.github/workflows/crc16.yml) workflows give the runner setup, exact pins and full replay arguments. For the additional Pascal-P5 replay, stage the [pinned P5 tools, compiler images and browser host](https://github.com/CrispStrobe/brickwright/tree/c5ab3e276673a3dd2cf96f874de5ff9983777778/services/pascal-variants/p5), then run:

```sh
python3 tools/test-bcd_decode-p5.py --ackdir "$ACKDIR" --images "$P5IMAGES" \
  --p5-tools "$P5TOOLS" --browser-cases "$TMPDIR/bcd-p5.json"
node "$P5TOOLS/verify-browser.mjs" "$P5IMAGES" "$ACKWASM" \
  "$P5_NATIVE_REFERENCE" "$TMPDIR/bcd-p5.json"
```
