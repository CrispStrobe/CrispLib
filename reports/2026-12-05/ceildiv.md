# Ceiling division qualification, 5 December 2026

The [module](../../docs/ceildiv.md) counts the blocks required for a nonnegative payload. The [catalog snapshot](ceildiv-seventeen-modules.jsonl) validates 153 module–consumer pairs. This integration executed 86 distinct pairs, including all nine ceiling-division pairs. The other 67 records carried forward from the [16-module date-validation snapshot](date-validation-sixteen-modules.jsonl) with matching source, fixture, replay and declared input hashes. In a temporary copy, changing a shared expected result or the ACK adapter caused the checker to reject its recorded output.

## Installed revisions

| Frontend | Immutable revision containing the tested implementation | PR |
| --- | --- | --- |
| CrispBASIC | [a31e707](https://github.com/CrispStrobe/crispbasic/commit/a31e707f3351828e9a8288e890aa339b1d9a4ba4) | [#121](https://github.com/CrispStrobe/crispbasic/pull/121) |
| CrispLogo | [c2e3dd0](https://github.com/CrispStrobe/CrispLogo/commit/c2e3dd0e9dabc8c835a2408f1f65968094fd0a11) | [#76](https://github.com/CrispStrobe/CrispLogo/pull/76) |
| Brickwright | [69b530d](https://github.com/CrispStrobe/brickwright/commit/69b530d4aeea0011ac579cfad133c10b23d34c9c) | [#2388](https://github.com/CrispStrobe/brickwright/pull/2388) |

The BASIC and Logo consumer workflows pin [the supplier replay and SDK inputs](https://github.com/CrispStrobe/CrispLib/tree/d5c90cdcff5355a69f3b9c2fd8bc149874656f22). Brickwright's generated worker can be reproduced from [its supplier revision](https://github.com/CrispStrobe/CrispLib/tree/45660cec85a6232e8901056aa0d7f9de900a02a2). Hosted check status and merge progress are available on the four PRs. [Supplier PR #25](https://github.com/CrispStrobe/CrispLib/pull/25)

### Follow-up qualification (6 December 2026)

The hosted BASIC and Logo workflow now replays ceiling division against [CrispLogo 31feccd](https://github.com/CrispStrobe/CrispLogo/commit/31feccd65fb48eacc675d060e1fca262cba9f713), which reconciles #76 with concurrent main changes, including date validation and browser compiler package checks. The immutable revision in the table above and the execution records below remain the original tested snapshot; this follow-up pin requires fresh hosted qualification. No new execution result is claimed here.

A second reconciliation with the now-merged integer-square-root frontend preserves both providers and their browser/package checks. The current workflow pin is [CrispLogo 827c314](https://github.com/CrispStrobe/CrispLogo/commit/827c3144035dbae424cbce84c0a3d2ffbf763f85). Hosted qualification of this revision is pending; the original execution receipts are unchanged.

## Executions

| Route | Verified behavior |
| --- | --- |
| C89 | The strict C build checked all 1,073,709,056 valid numerator/denominator pairs. For each pair it checked that the returned count covers the payload and that one fewer block would be insufficient. A separate Python oracle made 557,073 calls, including invalid inputs, integer limits and exact multiples. |
| ACK Pascal, Modula-2 and BASIC | The 25 shared vectors and language-specific controls passed on native EM22/EM44, Wasm-hosted EM22/EM44, Linux i386, DOS 8086 and CP/M-80. Both standalone and C-backed Pascal ran. ACK BASIC reused each input as the output. EM22 and CP/M-80 rejected missing C providers at link time. Combined C, Pascal, Modula-2 and BASIC programs also ran on the seven targets. |
| Cowgol | The direct caller and a PRNG composition passed on native Cgen, application Wasm and all seven ACK routes. Omitting the ceiling-division provider produced the expected missing-symbol diagnostic. |
| CrispBASIC | 51 reported executions covered native BBCSDL, C99, compact C89, WASI, EM22, EM44, Linux i386, CP/M-80 and the packaged browser interpreter. Both operands were tested with fractions and wide values. The staged package ran in seven fresh Chromium sessions, including the error handler. A Wasm build with GCD, integer square root and ceiling division installed together also passed. |
| CrispLogo | The interpreter, C99/C89 output, standalone JavaScript, WASI and four compact ACK targets passed. Both extracted browser packages ran, including a program that fed the batch count 16 to CRC-16 and obtained bytes 243 and 193. In the editable browser compiler, the downloaded JavaScript matched native compiler output byte for byte and twice printed 256 and 16 offline. |
| Brickwright JavaScript and Python | Each of the installed and separately injected SDKs passed in 68 fresh offline Chromium worker sessions across all 17 modules. Both consoles handled the block example, wide integer inputs and type errors. All 16 previously embedded Wasm images matched the preceding worker. The new provider is 270 bytes and has zero imports and zero initial memory pages. |

### Pascal-P5

Pascal-P5 compiled the standalone implementation and ran the same source in native EM44 and disconnected Chromium. Both hosts reproduced the expected output and P-code digest. Editing the payload from 32,767 to 32,640 reduced the block count from 256 to 255.

| Program | P-code bytes | SHA-256 on both hosts |
| --- | ---: | --- |
| 25 shared cases and two wide cases | 5,505 | `bfce778f7684a25a1085e6a8eb90e2dbce73f6f644b81292f37f25167a632d33` |
| 32,767 bytes | 1,105 | `a43d4c0b5b357264ec1c879b712bded1b9cc5477dd844aff45c963d20d583aa5` |
| 32,640 bytes | 1,105 | `4f895906124ffa07bb3731f67709e74dd6913378c7028ef234163ba70d802a3e` |

## Target costs

The baseline and unused-archive executables were byte-identical on all seven runs. Linked-image deltas include the call sites and any compiler division helpers. Stack measurements use the separate [workspace probe](../../tests/ceildiv-ack/workspace.c), which exercises zero, zero divisor, and maximum-numerator cases. Values describe this application's measured change.

| Target | Baseline bytes | Linked bytes | Image increase | Stack increase |
| --- | ---: | ---: | ---: | ---: |
| EM22, native and Wasm-hosted | 1,645 | 1,719 | 74 B | 6 B on native EM |
| EM44, native and Wasm-hosted | 1,887 | 1,963 | 76 B | 12 B on native EM |
| CP/M-80 | 5,582 | 5,744 | 162 B | 14 B |
| Linux i386 | 3,938 | 4,094 | 156 B | Unmeasured |
| DOS 8086 | 3,022 | 3,140 | 118 B | Unmeasured |

## Reproduce

```sh
python3 tools/generate-ack-bindings.py --check
python3 tools/test-ceildiv-core.py
source=$(mktemp -d)
git archive e00d182c | tar -xf - -C "$source"
(cd "$source" && python3 tools/check-catalog.py --require-all --evidence reports/2026-12-05/ceildiv-seventeen-modules.jsonl)
python3 tools/test-ceildiv-ack.py --ack "$ACKDIR" --target em22 --target em44
python3 tools/test-ceildiv-cowgol.py cgen --cowgol "$COWGOL_SDK"
python3 tools/test-ceildiv-p5.py --ackdir "$ACKDIR" --p5-tools "$P5TOOLS" \
  --images "$P5IMAGES" --browser-cases "$TMPDIR/ceildiv-p5.json"
node "$P5TOOLS/verify-browser.mjs" "$P5IMAGES" "$ACKWASM" \
  "$P5_NATIVE_REFERENCE" "$TMPDIR/ceildiv-p5.json"
```

The [ACK](../../.github/workflows/ack.yml), [Cowgol](../../.github/workflows/cowgol.yml), [BASIC and Logo](../../.github/workflows/basic-logo.yml) and [worker](../../.github/workflows/crc16.yml) workflows give the complete target, compiler, emulator and installed-package arguments. Use the [Pascal-P5 staging instructions](https://github.com/CrispStrobe/brickwright/tree/c5ab3e276673a3dd2cf96f874de5ff9983777778/services/pascal-variants/p5) for the native reference and browser-hosted ACK interpreter.
