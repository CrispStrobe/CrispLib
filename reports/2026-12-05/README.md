# Execution records, 5 December 2026

## CRC-16 and signed lower-bound search

The [combined execution record](search-and-crc16.jsonl) covers two modules and nine consumers per module. Each entry comes from an actual replay and identifies the primary C source, language fixture and replay script by SHA-256. The target combinations exercised by those replays are listed below.

```sh
python3 tools/check-catalog.py --evidence reports/2026-12-05/search-and-crc16.jsonl --require-all
```

| Search consumer | Execution and coverage |
| --- | --- |
| C | Native C89, C99 and C11. The C89 provider matched Python’s `bisect_left` in 69,711 cases, including every signed 16-bit key. Separate tests exercised null pointers, output preservation and very large bounds. |
| ACK Pascal, Modula-2 and BASIC | Standalone Pascal and three C-backed callers each ran all twelve shared vectors on seven routes. EM22 and EM44 ran in the native and Wasm-hosted interpreters, Linux i386 ran in QEMU, and CP/M-80 and DOS86 ran in emulators. Three missing-provider links were refused. [Measurements](../../docs/ack-search.md) |
| Cowgol | The Cgen host, standalone Wasm application and seven ACK routes all exercised the common vectors, slices, positions above 255 and array alignment. The native Clang build also ran the generated caller and C provider with alignment traps. [Calling and build details](../../docs/search-cowgol.md) |
| CrispBASIC and CrispLogo | Each exercised its native interpreter, native rich and compact generated C, a Node/WASI application, EM22, EM44, i386, CP/M-80 and a Chromium interpreter worker. The BASIC browser interpreter ran the BASIC source provider. The suites logged 24 BASIC and 31 Logo native, WASI or retro results, plus seven Chromium runs. Logo also exercised its rich list reader and standalone source implementation. [Examples and replay details](../../docs/search-basic-logo.md) |
| Brickwright JavaScript and Python | Both called a rebuilt freestanding C provider in fresh offline workers under Chromium 151.0.7922.34. Search covered signed edges, duplicate keys, invalid arguments, the maximum 32,767-element input and repeated worker startup. CRC and search together ran in eight fresh worker sessions. [SDK and rebuild](../../docs/brickwright.md) |

The CP/M startup used for the small BASIC example reserves 512 bytes of stack. The larger BASIC vector application and the Logo reader examples use a rebuilt startup with a 4 KiB reservation. The replay checks the original startup’s digest, assembles a per-application replacement and links it without modifying the installed SDK. The minimum stack depends on the application and its reader.

The same qualification run exercised CRC-16 again in all nine consumers. The original per-route breakdown and historical hashes follow.

## Downstream regressions

| Consumer PR | Results at the tested revision |
| --- | --- |
| [CrispBASIC #93](https://github.com/CrispStrobe/crispbasic/pull/93) at `0d621339` | The compact compiler suite passed all 32 tests with the pinned BBCSDL interpreter. The unmodified `npm test` command passed in 24.6 seconds (465 passed, one macOS-specific skip). The same tests also passed with concurrency three. The full compiler command reported 2,099 passed, 41 skipped and two debugger failures. The transcript test passed in isolation on both the base and this revision. The breakpoint test hit LeakSanitizer’s ptrace restriction on both revisions. It passed with ASan and UBSan active and leak detection disabled. |
| [CrispLogo #37](https://github.com/CrispStrobe/CrispLogo/pull/37) at `fae91dd2` | All 84 default CTest cases passed and the opt-in native reporter regression passed. |
| [Brickwright #2289](https://github.com/CrispStrobe/brickwright/pull/2289) at `6a2a1de7` | On Node 24.22.3, all three tests in `test/code-example-console-runtimes.test.mjs` passed. Both console languages exercised the search and CRC calls and all 12 existing lessons. The DOS bench also passed its 12 pseudocode examples. |

## Original CRC-only checkpoint

Each line of [crc16.jsonl](crc16.jsonl) came from a successful replay. It
records the module and consumer identifiers and the SHA-256 hashes of the C
source, language fixture and replay script. Replays produce fresh records in
CI. This saved record allows the tested files to be compared with the
[original CRC-only checkpoint](https://github.com/CrispStrobe/CrispLib/tree/c03201e277c928d2aeacae783d93d0fd65563777). Run the following at that revision.

```sh
python3 tools/check-catalog.py --evidence reports/2026-12-05/crc16.jsonl --require-all
```

| Executed scope | Result |
| --- | --- |
| Clang C89, C99 and C11 on Linux x86-64 | All three native programs passed. The C89 library passed the independent oracle, all 65,536 incoming states, every split of the shared vectors and invalid-pointer controls. |
| ACK C, standalone Pascal, C-backed Pascal, Modula-2 and ACK BASIC | All five programs passed on full EM22/EM44, on the Wasm-hosted versions of each runner, on i386 and in CP/M-80 and DOS-8086 emulation. The 35 results were reproduced with ACK rebuilt from pinned source. |
| Cowgol | Nine executions passed using Cgen or direct EM. The omitted-provider link failed on every route. |
| CrispBASIC and CrispLogo | Nine routes per language passed the shared vectors. Seventeen used the C provider. The restricted BBC BASIC browser interpreter used the BASIC source implementation. Separate error tests exercised argument types, evaluation order and range errors. |
| Brickwright console | Two fresh JavaScript workers and two fresh Skulpt workers passed offline in Chromium 151.0.7922.34. The integrated worker module matched a rebuild from the qualified compiler and sources byte-for-byte. |

Frontend revisions, build flags, example programs and diagnostic details
are in the [ACK](../../docs/ack-crc16.md), [Cowgol](../../docs/cowgol.md),
[BASIC/Logo](../../docs/basic-logo.md) and [Brickwright](../../docs/brickwright.md)
guides. The [C API guide](../../docs/crc16.md) records the host size delta.
