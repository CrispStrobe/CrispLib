# Gregorian month length across nine consumers

The C89 provider matched Python's `calendar.monthrange` for all 119,988 valid dates in the supported year/month domain. The checked C API was exercised with a null pointer and unchanged output sentinels on invalid dates. The [37 shared cases](../../tests/vectors/calendar.tsv) include every month, the year endpoints, leap centuries, common centuries and invalid arguments. The provider, ABI, input files and per-language fixtures are identified by the [module descriptor](../../abi/modules/calendar.json) and [qualification inventory](../../abi/qualification/crisp.calendar.json).

| Consumer | What executed |
| --- | --- |
| C | Exhaustive native C89 replay, invalid arguments and a calendar-seeded PRNG application. The checked C API and scalar entry point also ran directly from ACK archives on each target below. |
| Pascal | Independent classical Pascal and C-backed Pascal each ran on EM22 and EM44, native and Wasm-hosted, and on Linux i386 under QEMU, CP/M-80 and DOS 8086. The six-module application ran on all seven routes with standalone, C-backed and mixed providers. |
| ACK Modula-2 and ACK BASIC | Each language ran its own 37-case program and a six-module application on those seven routes. The shared-calendar program also checks BASIC input/output aliasing. EM22 link controls verify that dropping the C core fails on the expected symbol. |
| Cowgol | Calendar-only and calendar-plus-PRNG programs passed on native Cgen, application Wasm and all seven ACK routes. Every route checked for the expected missing symbol when the calendar provider was omitted. |
| CrispBASIC | 61 checks passed across native BBCSDL, rich C99, compact C89, Wasm/WASI, EM22, EM44, Linux i386, CP/M-80 and the packaged Chromium interpreter. In a single BASIC program, a PRNG draw selects April 2024, then its 30 days seed the next draw, producing 5130 in both C dialects. |
| CrispLogo | Host interpreter, C99, C89, compiled Wasm/WASI, EM22, EM44, Linux i386 and CP/M-80 all fed February 2000's 29 days into CRC-16/CCITT-FALSE. The result was 0x226C. Six packaged Chromium calendar cases also passed. |
| Brickwright JavaScript and Python | The two installed worker SDK copies matched the supplier build byte for byte. The staged and installed suites each ran 24 fresh Chromium workers offline. Both languages rejected incorrect types, guarded wide integers and passed February 2000's length to the PRNG, yielding 4959. |

The [54-row catalog record](calendar-six-modules.jsonl) contains one fresh row per module and consumer. The five previous modules were replayed with their existing host fixtures. Their historical wider target matrices remain documented in the [five-module report](hex.md). For the calendar module the table above gives the full local matrix. Repeated target runs are deduplicated in the catalog.

### Executed C archive measurements

Each row links the same C caller three ways and executes every image. Supplying an unreferenced calendar archive produced exactly the baseline bytes. The used variant checks both public functions and prints 29. The delta includes the caller and any runtime helpers pulled in by the toolchain.

| ACK target | Baseline / unused (bytes) | Used (bytes) | Delta (bytes) |
| --- | ---: | ---: | ---: |
| EM22, native and Wasm runner | 1,667 | 1,897 | 230 |
| EM44, native and Wasm runner | 1,907 | 2,199 | 292 |
| CP/M-80 | 5,604 | 6,006 | 402 |
| DOS 8086 | 3,036 | 3,376 | 340 |
| Linux i386 | 3,950 | 4,717 | 767 |

The standalone calendar Wasm embedded in Brickwright is 318 bytes, has zero imports and starts with zero linear-memory pages. The complete six-module worker SDK is 19,184 bytes. [Worker setup and reproducible hash](../../docs/brickwright.md)

### Reproduce the checks

```sh
python3 tools/test-calendar-core.py
python3 tools/generate-ack-bindings.py --check
python3 tools/test-calendar-ack.py --ack "$ACKDIR" --target em22 --target em44
python3 tools/measure-calendar-ack.py --ack "$ACKDIR" --target em22 --target em44
python3 tools/test-calendar-cowgol.py cgen --cowgol "$COWGOL_SDK"
python3 tools/check-catalog.py --require-all --evidence reports/2026-12-05/calendar-six-modules.jsonl
```

The catalog compares each stored row with the current source files. To repeat the linked targets, browser builds and installed worker executions, use the exact toolchain revisions and arguments in the [ACK](../../.github/workflows/ack.yml), [Cowgol](../../.github/workflows/cowgol.yml), [BASIC and Logo](../../.github/workflows/basic-logo.yml) and [C and Brickwright](../../.github/workflows/crc16.yml) workflows.

| Downstream pull request | Calendar implementation used for the supplier replay |
| --- | --- |
| [CrispBASIC #106](https://github.com/CrispStrobe/crispbasic/pull/106) | [Compiler and packaged BBCSDL interpreter at 402aa431](https://github.com/CrispStrobe/crispbasic/commit/402aa4311b734d9d227611c33262b439b2adb241) |
| [CrispLogo #53](https://github.com/CrispStrobe/CrispLogo/pull/53) | [Interpreter, compiler and packaged browser build at fe47dc35](https://github.com/CrispStrobe/CrispLogo/commit/fe47dc357d56af74ba9f5020615a46ad9b1501c6) |
| [Brickwright #2326](https://github.com/CrispStrobe/brickwright/pull/2326) | [Installed Code-tab worker SDK and its mirror at ff5f02df](https://github.com/CrispStrobe/brickwright/commit/ff5f02df969a9171248174f7dbd84fcfe94f9b9b) |

These are local execution measurements on the named host and emulators. Board hardware, system time, historical calendar cutovers and time-zone conversion have separate qualification requirements.
