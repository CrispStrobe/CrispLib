# Execution records, 5 December 2026

The [integer square root report](isqrt.md) covers the complete input domain, installed frontends, offline Pascal-P5 and the [16-module catalog snapshot](isqrt-sixteen-modules.jsonl).

The [Gregorian calendar report](calendar.md) covers the nine consumer APIs, the measured ACK link costs and the installed browser worker packages.

The [CRC-8 report](crc8.md) records a streaming checksum across all nine consumers, with [nine source-bound receipts](crc8-consumers.jsonl). The [Base64 report](base64.md) covers the decoder baseline. The [GCD qualification](gcd.md) covers all nine language interfaces, the merged JSON worker and the executed target sizes.

The [population-count report](popcount16.md) gives the nine consumer results, both exhaustive Pascal comparisons, CP/M stack measurements and the 99-row catalog. The [Pascal-P5 replay](popcount16-p5.md) includes the native and offline browser P-code hashes for an edited caller.

The [eight-module Q8.8 report](q8.md) records all nine consumers, the independent Pascal implementation and the exhaustive C arithmetic oracle. The [seven-module INI report](ini.md) covers bounded configuration lookup, small-target stack and linked code costs, and the installed frontend revisions. The [JSON report](json.md) records the six-module tokenizer milestone, and the [hexadecimal report](hex.md) records the five-module decoder milestone. The PRNG results below describe the earlier four-module baseline.

## Explicit-state PRNG and four-module integration

All **36 module/consumer pairs** passed. The [saved execution record](prng-sort-search-crc16.jsonl) contains one row per pair for CRC-16, lower-bound search, range sort and the PRNG. Each row identifies the C source, language fixture and replay by SHA-256. The nine PRNG rows also bind their public header, vectors and the per-consumer provider inputs listed in the [qualification inventory](../../abi/qualification/crisp.prng.json). Editing the standalone Pascal or BASIC provider invalidates the affected PRNG row. The route counts below come from the executions, with the JSONL records deduplicated by module and consumer.

```sh
python3 tools/check-catalog.py --require-all --evidence reports/2026-12-05/prng-sort-search-crc16.jsonl
python3 tools/generate-ack-bindings.py --check
python3 tests/catalog/test-coverage.py
```

| Executed route | Result |
| --- | --- |
| Host C | Clang 19.1.7 built the single- and four-module applications as strict C89, C99 and C11. All 65,536 signed 16-bit inputs matched Python integer arithmetic. One cycle reached every valid state. The earlier CRC, search and sort host oracle suites also passed. [Host test](../../tools/test-prng-core.py) |
| Standalone Pascal and C-backed Pascal | Each provider matched an addition-only Pascal oracle for **all 65,536 inputs** on EM22, EM44, Linux i386 in QEMU and emulated CP/M-80. This adds eight exhaustive target executions. [Oracle](../../tests/prng-domain/domain.p) · [Replay](../../tools/test-prng-domain.py) |
| ACK C, Pascal, Modula-2 and BASIC | Four PRNG-only language/provider configurations ran on seven routes, for 28 guest applications. Six four-module configurations ran on each route, for 42 more. The routes cover native and Wasm-hosted EM22 and EM44, Linux i386, CP/M-80 and DOS86. Each direct C archive test ran baseline, unreferenced and used variants. [Calls, image costs and commands](../../docs/prng-ack-cowgol.md) |
| Cowgol | Single- and four-module applications passed on native Cgen, application Wasm and the seven ACK routes. Every route refused the omitted PRNG provider and passed its own four-module catalog check. |
| CrispBASIC and CrispLogo | Each passed nine routes through the native interpreter, host C89/C99, rich Node/WASI, compact EM22, EM44, i386 and CP/M-80, and a Chromium interpreter worker. Seventeen of the 18 paths used C. The restricted browser BBCSDL ran the BASIC implementation. PRNG-only CP/M examples used the stock 512-byte startup stack. The four-module examples used 4096 bytes. [Commands and provider selection](../../docs/prng-basic-logo.md) |
| Brickwright JavaScript and Python | Sixteen fresh offline Chromium workers ran against the installed SDK, and another sixteen ran against the supplier build. Both modes produced identical eight-row records. The installed assets matched a fresh build, including its 279-byte, import-free PRNG Wasm module. [Worker guide and hashes](../../docs/brickwright.md) |

The four-module C example generates values, sorts them, finds the middle value with lower-bound search and checks the CRC of the sorted low bytes. The BASIC and Logo examples compute the CRC of `123456789` and use its value as a PRNG seed. All nine frontend APIs are listed in the [PRNG guide](../../docs/prng.md).

| Downstream change | Tested revision and local result |
| --- | --- |
| [CrispBASIC #96](https://github.com/CrispStrobe/crispbasic/pull/96) | [8a7ffc8](https://github.com/CrispStrobe/crispbasic/commit/8a7ffc812e1946479ee406682df23cd43a1a14be) passed both PRNG application suites on all nine routes and 34/34 compact compiler tests. |
| [CrispLogo #39](https://github.com/CrispStrobe/CrispLogo/pull/39) | [eb69de4](https://github.com/CrispStrobe/CrispLogo/commit/eb69de4e863418855f8e6365f6adf92ee561f7ac) passed both suites on all nine routes, four focused opted-in compiler tests, and 84/84 native tests in a serial replay. A parallel run crossed a throughput benchmark's timing threshold. |
| [Brickwright #2297](https://github.com/CrispStrobe/brickwright/pull/2297) | [04cf4ce](https://github.com/CrispStrobe/brickwright/commit/04cf4cee97fa163f8d1fe469dbd07fdbb6123e18) passed the installed worker replay and all three downstream console-runtime tests. |

The [supplier PR](https://github.com/CrispStrobe/CrispLib/pull/4) builds on sort PR #3. The checks above were run locally against the published source trees. Each PR's Checks tab tracks its hosted runs. Physical board execution and interactive Brickwright package installation remain separate roadmap items.

## Bounded sort, search and CRC-16

At [sort revision c105f99](https://github.com/CrispStrobe/CrispLib/tree/c105f9939b699a1f02a3dc4b83c05c824cdc3fb6), the [three-module execution record](sort-search-crc16.jsonl) contains one fresh passing row for each of the 27 module/consumer pairs. Each row identifies the primary C source, consumer fixture and replay script by SHA-256. The rows are deduplicated across target runs. The table lists the separately exercised routes.

```sh
python3 tools/check-catalog.py --evidence reports/2026-12-05/sort-search-crc16.jsonl --require-all
python3 tools/generate-ack-bindings.py --check
```

| Sort consumer | Result |
| --- | --- |
| Native C | Clang 19.1.7 built the public API under C89, C99 and C11. The C89 shared library matched Python’s `sorted()` in 27,082 range cases. The longest input had 32,767 elements. [Host link and stack measurements](../../docs/sort.md#host-qualification-and-link-cost) |
| ACK C, standalone Pascal, Pascal/C, Modula-2 and ACK BASIC | Each of four language callers passed on EM22 and EM44 in native and Wasm-hosted interpreters, Linux i386 in QEMU, CP/M-80 and DOS86. Three direct C image variants also executed on all seven routes. The unused archive left each baseline image byte-identical. [Image sizes and reproducer](../../docs/sort-ack-cowgol.md#executed-coverage) |
| Cowgol | Nine routes passed, covering native Cgen with alignment checks, application Wasm and the seven ACK executions. The test sorts an interior slice, crosses index 255 and checks neighboring values. Removing the C provider failed to link on all nine routes. |
| CrispBASIC and CrispLogo | Twelve shared vectors ran on nine routes per language, including native interpreters, rich C99/compact C89 host applications, Node/WASI, EM22, EM44, Linux i386, CP/M-80 and Chromium interpreter workers. The restricted BASIC worker runs the BASIC ordering provider. The CP/M sort examples used a 4 KiB startup stack. [Frontend build and storage details](../../docs/sort-basic-logo.md) |
| Brickwright JavaScript and Python | Chromium 151.0.7922.34 ran all three modules twice per language in fresh offline workers. Both the supplier-injected SDK and the installed downstream integration passed. The installed SDK matched a fresh build. Its sort module has 617 bytes and zero imports. [Worker commands and SDK digest](../../docs/brickwright.md) |

The CP/M-80 extrema case initially failed in both Pascal/C and Cowgol. A direct signed comparison on this target put 32767 before −32768. The corrected C provider resolves opposite signs before comparing the remaining values. The final replays above use the [corrected provider revision](https://github.com/CrispStrobe/CrispLib/commit/08c26a51778de3a2a2a24c6f5822eb4b8474a530).

The [CrispLib PR](https://github.com/CrispStrobe/CrispLib/pull/3) targets the search branch. Frontend changes are in [CrispBASIC #95](https://github.com/CrispStrobe/crispbasic/pull/95), [CrispLogo #38](https://github.com/CrispStrobe/CrispLogo/pull/38) and [Brickwright #2295](https://github.com/CrispStrobe/brickwright/pull/2295). The records describe local executions on the listed hosts, interpreters and emulators.

### Using all three modules together

The [C program](../../tests/sort-c/combined.c) exercised all three public headers and providers together under C89, C99 and C11. The [Cowgol program](../../tests/sort-cowgol/combined.cow) sorted a slice, searched for a duplicate and verified CRC-16 in the same application on all nine Cowgol routes. Both language workers in Brickwright sorted and searched the same container before checking a CRC in the same session.

The [combined Pascal caller](../../tests/ack-pascal/modules.p) reused the same named array for sort and search. All-Pascal, all-C-backed and mixed-provider configurations passed on each of the seven ACK routes (21 executions). The [Modula-2 caller](../../tests/ack-modules/all.mod) and [ACK BASIC caller](../../tests/ack-modules/all.bas) also passed on each route (14 executions). Modula-2's generated definitions now import a common array type. Standalone and C-backed Pascal also passed an independent 1,000-case CP/M test of valid and invalid range arguments after a fix for negative exclusive limits.

At [CrispBASIC revision c987de7](https://github.com/CrispStrobe/crispbasic/pull/95) and [CrispLogo revision 5b15d24](https://github.com/CrispStrobe/CrispLogo/pull/38), combined programs used CRC, sort and search in a single application. The combined applications passed on all nine routes per language, including compact CP/M, rich Node/WASI and both Chromium interpreter workers. The combined Logo browser build matched the expected hashes for all 14 provider inputs. The updated BASIC compact compiler passed its 33 tests, including its BBCSDL oracle. Its default npm suite had 465 passes and one macOS-only skip on Linux. Logo passed all 84 tests with the project's `tests` preset. [Brickwright revision 3a01ae2](https://github.com/CrispStrobe/brickwright/pull/2295) passed its three normal console-runtime tests covering Python, JavaScript and the 8086 examples.

## Earlier CRC-16 and signed lower-bound search checkpoint

At [search revision 942ab904](https://github.com/CrispStrobe/CrispLib/tree/942ab904cd0d10dc0ec537fba107e38b28bbd953), the [combined execution record](search-and-crc16.jsonl) covers two modules and nine consumers per module. Each entry comes from an actual replay and identifies the primary C source, language fixture and replay script by SHA-256. The target combinations exercised by those replays are listed below.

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
