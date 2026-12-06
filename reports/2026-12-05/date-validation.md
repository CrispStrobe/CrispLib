# Gregorian date validation, 5 December 2026

Calendar 1.1 adds an integer predicate to the existing Gregorian module. It accepts civil years 1–9999. The C89 and standalone Pascal implementations reuse their respective month-length functions. The [public API](../../docs/calendar.md) lists the calls for all nine consumers. The [28 date vectors](../../tests/vectors/date-valid.tsv) exercise year bounds, leap centuries, month ends, and invalid values in each argument. The [37 month-length cases](../../tests/vectors/calendar.tsv) still exercise the original entry points.

The [catalog snapshot](date-validation-sixteen-modules.jsonl) validates all 144 pairs across 16 modules and nine consumers. This integration generated 114 distinct records, including every calendar row. The remaining 30 are the matching CrispBASIC and CrispLogo records for the other 15 modules from the [previous snapshot](isqrt-sixteen-modules.jsonl). The snapshot records local executions. Changing the stored result for 1900-02-29 in a temporary SDK copy caused the catalog verifier to reject the old calendar evidence. Each PR reports its hosted CI separately.

| Installed consumer | Revision used in original local replay | Review |
| --- | --- | --- |
| CrispBASIC | [1611b705](https://github.com/CrispStrobe/crispbasic/commit/1611b705067437df9b32f3b5753df5a969cacbc9) | [#119](https://github.com/CrispStrobe/crispbasic/pull/119) |
| CrispLogo | [002a467b](https://github.com/CrispStrobe/CrispLogo/commit/002a467bc74aea4fda5f2b45a8b7ebaab7778950) | [#75](https://github.com/CrispStrobe/CrispLogo/pull/75) |
| Brickwright | [59cf7f5d](https://github.com/CrispStrobe/brickwright/commit/59cf7f5db0f8b1b2d12e569a50acd96862b6eb60) | [#2381](https://github.com/CrispStrobe/brickwright/pull/2381) |

## Hosted integration refresh (6 December 2026)

The historical local execution snapshot above remains source-bound; it is not relabelled as evidence for newer commits. The installed-frontend workflow pins now target the following revisions for fresh hosted replay:

| Consumer | Hosted replay pin | Reason |
| --- | --- | --- |
| CrispBASIC | [275aff11](https://github.com/CrispStrobe/crispbasic/commit/275aff1174ba9cc3f8183a083c6a7083db9b2503) | Actual #119 main merge; includes intervening compiler CLI/target changes. |
| CrispLogo | [8d82b1de](https://github.com/CrispStrobe/CrispLogo/commit/8d82b1de61c6f41a622ad579f8c26fcf0d7308e5) | Actual #75 main merge; its qualified head was `999966dc`. Concurrent main changes include JavaScript export and desktop qualification updates; fresh hosted replay is required. |
| Brickwright | [837e1687](https://github.com/CrispStrobe/brickwright/commit/837e16879549a9696a9896347230ba33874ba29c) | Actual #2381 main merge; installed SDK and overlay workers remain identical, and calendar and square-root regressions are retained. |

These refreshed pins require successful hosted BASIC/Logo and C core/Brickwright replays before the supplier PR is merged. No new local execution result is claimed here.

## Executed programs

| Consumer | Result |
| --- | --- |
| C89 | For every one of the 119,988 valid year/month combinations, Python supplied the independent expected month length. C checked each day from 0 through 32, covering 3,959,604 triples. The fixture also exercised native integer extremes, invalid years and months, null output and the checked month-length API’s unchanged output on error. |
| Pascal, Modula-2, ACK BASIC | Native and Wasm-hosted EM22/EM44, Linux i386, CP/M-80 and DOS 8086 each ran the vectors and a composed program. Pascal ran with both the standalone and C-backed providers. BASIC also passed an input variable as the output. The foreign-link tests on EM22 and CP/M required the missing date symbol when the provider was omitted. |
| Cowgol | The calendar-only and calendar-plus-PRNG programs ran on native Cgen, application Wasm and all seven ACK routes. Every route required a link diagnostic naming the missing provider when it was omitted. |
| CrispBASIC | 98 checks passed across BBCSDL, rich C99, compact C89, WASI, EM22, EM44, Linux i386, CP/M-80 and the packaged browser interpreter. Thirteen checks ran in fresh Chromium sessions. A native BBCSDL program loaded calendar, GCD and integer square root together. Its three printed values were 29, 1 and 0. The library definitions occupy distinct line numbers. |
| CrispLogo | 101 checks passed across the interpreter, generated C99/C89, WASI, EM22, EM44, Linux i386, CP/M-80 and the packaged browser interpreter. Eleven checks ran in fresh Chromium sessions. Passing the result of validating 2000-02-29 into CRC-16 produced bytes 241 and 209. |
| Brickwright JavaScript and Python | The installed and separately injected worker SDKs each passed 64 fresh offline Chromium sessions, covering both languages and all 16 modules. Both console languages accepted 2000-02-29 and rejected 1900-02-29. Invalid types raised a type error and out-of-range integers returned zero, including values that would wrap to valid Wasm arguments. The normal console suite also passed its 36 lessons. |

The updated BASIC frontend also rebuilt and staged its interpreter with the earlier month-only SDK. It printed 29 for February 2000 in Chromium. When given that earlier receipt for the new date-capable runtime, packaging rejected the input mismatch.

### Pascal-P5

Pascal-P5 1.4 compiled and executed the standalone table and the edited caller on the native ACK host and in disconnected Chromium. The P-code matched byte for byte between hosts.

| Program | Output | P-code bytes | SHA-256 |
| --- | --- | ---: | --- |
| All 28 date vectors | All 28 expected results | 6,849 | `bf844e5f348ece57d6c2e3ef0554494c3c1af1e3e8e6fe324b667e0110d6d163` |
| Original caller, 1900-02-29 | 0 | 2,051 | `354e1d1e82afce8dfcd65e589885d6696a8032934424efa329b436e401cdcea8` |
| Edited caller, 2000-02-29 | 1 | 2,051 | `04613796ac61f4a22c962f9065006b03814558d52ba175385192ff0aca555c5e` |

### Linked image size

Each row compares the same test application without the library, with an unreferenced calendar archive, and with all three C entry points in use. The first two images were byte-identical on every target. The last column includes the added call sites and any compiler runtime helpers.

| ACK target | Baseline and unused archive | Calendar 1.1 in use | Increase |
| --- | ---: | ---: | ---: |
| EM22, native and Wasm-hosted | 1,667 B | 1,955 B | 288 B |
| EM44, native and Wasm-hosted | 1,907 B | 2,259 B | 352 B |
| Linux i386 | 3,950 B | 4,844 B | 894 B |
| CP/M-80 | 5,604 B | 6,114 B | 510 B |
| DOS 8086 | 3,036 B | 3,460 B | 424 B |

The Brickwright calendar module grew from 318 to 377 bytes and has zero imports and zero initial memory pages. The other 15 embedded Wasm images matched the integer-square-root SDK byte for byte. Both installed copies of the 48,508-byte worker module have SHA-256 `29574b82a94b2ecf800897a4ec8ade6b2cd7910d792d464f34429e89ef770f7a`.

## Reproduce

```sh
python3 tools/generate-ack-bindings.py --check
source=$(mktemp -d)
git archive 6456fb6a | tar -xf - -C "$source"
(cd "$source" && python3 tools/check-catalog.py --require-all --evidence reports/2026-12-05/date-validation-sixteen-modules.jsonl)
python3 tools/test-calendar-core.py
python3 tools/test-calendar-ack.py --ack "$ACKDIR" --target em22 --target em44
python3 tools/test-calendar-cowgol.py cgen --cowgol "$COWGOL_SDK"
python3 tools/test-calendar-p5.py --ackdir "$ACKDIR" --p5-tools "$P5TOOLS" \
  --images "$P5IMAGES" --browser-cases "$TMPDIR/calendar-p5.json"
node "$P5TOOLS/verify-browser.mjs" "$P5IMAGES" "$ACKWASM" \
  "$P5_NATIVE_REFERENCE" "$TMPDIR/calendar-p5.json"
```

The [workflow commands](../../.github/workflows) specify the SDKs, emulators, installed frontend revisions, package builds and missing-provider checks. The [Pascal-P5 host instructions](https://github.com/CrispStrobe/brickwright/tree/c5ab3e276673a3dd2cf96f874de5ff9983777778/services/pascal-variants/p5) specify the compiler and interpreter images for the separate P5 replay.
