# Bounded INI lookup qualification

The seventh CrispLib module reads named INI values through the C89 ABI and language-specific adapters. It uses the stream parser in inih r63, upstream commit `611ab51f8dd7ec583543815b0de693495045fbf8`. The admitted files, original and shipped hashes, reversible portability patch and BSD-3-Clause notice are recorded in the [inventory](../../vendor/inih/provenance.json). The host check verifies those hashes and rebuilds the original files from the shipped sources.

## Behavior

Section, key, two LF separators and document together occupy at most 127 bytes. Names are case-sensitive and each may occupy 31 bytes. The first matching assignment supplies the value. A malformed later line invalidates the whole lookup. A present empty value, a missing key and an undersized destination have distinct results. The C copy API accepts exact in-place extraction and preserves the destination on any failure. [API and examples for every language](../../docs/ini.md)

| Consumer | What executed |
| --- | --- |
| C | Strict C89, C99 and C11 programs. Thirty shared vectors and 815 independently constructed cases checked syntax, lookup, returned fields, exact or insufficient capacity and destination guards. The freestanding object had no unresolved symbols. |
| ACK Pascal, Modula-2 and ACK BASIC | Real language callers executed the 30 lookup cases in native EM22/EM44, Wasm-hosted EM22/EM44, Linux i386, CP/M-80 and DOS86. Seven-module callers and deliberately unlinked providers exercise composition and linkage. |
| Cowgol | The same lookup cases and a seven-module application ran through native Cgen, application Wasm and seven ACK guest routes. |
| CrispBASIC and CrispLogo | Programs exercise byte staging and value fields through native interpreters, rich C99 and compact C89, Node/WASI, EM22, EM44, Linux i386, CP/M-80 and interpreted Chromium workers. The restricted BASIC runtime cleared the staged request across an in-language `RUN` and `CLEAR`. The Logo replay checked repeated host-session evaluations and executed a relocated browser package. Both browser distribution paths checked their notices and source hashes. [Build and replay instructions](../../docs/ini-basic-logo.md) |
| Brickwright JavaScript and Python | Each console returned whole value strings in real Code-tab workers. Both the supplier SDK and the installed SDK ran 28 fresh offline workers, including a program which reads hexadecimal JSON from INI, decodes and tokenizes it, then uses the result in all four other modules. Both installed copies matched a fresh build. |

## Resource measurements

| C guest | Linked image increase when the field API is called | Stack observation on a direct C application using both public APIs |
| --- | ---: | --- |
| EM22 | 1,112 bytes | Smallest passing interpreter limit rose from 251 to 389 bytes |
| EM44 | 1,184 bytes | Smallest passing interpreter limit rose from 351 to 575 bytes |
| Linux i386 | 2,267 bytes | |
| CP/M-80 | 2,649 bytes | Peak observed depth rose from 82 to 318 bytes |
| DOS86 | 1,624 bytes | |

Adding the unused archive preserved baseline guest image bytes on every measured route. The C stack fixture stores its request and destination outside the stack. The stock CP/M startup reserved 512 bytes, leaving 194 bytes on the exercised direct C paths. Adapters and applications with local buffers have their own stack costs. The freestanding Brickwright copy provider was 1,686 bytes, imported no functions or memory and used a single 64 KiB page. [ACK/Cowgol measurements and commands](../../docs/ini-ack-cowgol.md) · [Worker binary hashes](../../docs/brickwright.md#build-and-replay)

## Installed revisions

| Repository | PR | Source used by supplier CI |
| --- | --- | --- |
| CrispLib | [#7](https://github.com/CrispStrobe/CrispLib/pull/7) | Builds on the six-module tokenizer in [#6](https://github.com/CrispStrobe/CrispLib/pull/6) |
| CrispBASIC | [#100](https://github.com/CrispStrobe/crispbasic/pull/100) | [47b5d743](https://github.com/CrispStrobe/crispbasic/commit/47b5d743321f248590f3248efcb77d962b9b7664) |
| CrispLogo | [#43](https://github.com/CrispStrobe/CrispLogo/pull/43) | [c246620e](https://github.com/CrispStrobe/CrispLogo/commit/c246620e6b16518bcfe081160d1c0cd4b08280cb) |
| Brickwright | [#2308](https://github.com/CrispStrobe/brickwright/pull/2308) | [eda289b8](https://github.com/CrispStrobe/brickwright/commit/eda289b8bd95595107bf82e4ca4dc0bf263dffcb) |

GitHub Actions runs the [C/worker checks](../../.github/workflows/crc16.yml), [ACK checks](../../.github/workflows/ack.yml), [Cowgol checks](../../.github/workflows/cowgol.yml) and [BASIC/Logo checks](../../.github/workflows/basic-logo.yml). Each PR's checks page reports its hosted result.

## Reproduction

From the repository root, run the host and binding checks and validate the recorded execution evidence against this revision.

```sh
CC=clang python3 tools/test-ini-core.py
python3 tools/generate-ack-bindings.py --check
python3 tools/check-catalog.py --require-all --evidence reports/2026-12-05/ini-seven-modules.jsonl
```

The [63 execution records](ini-seven-modules.jsonl) passed the full catalog check for all seven modules and all nine consumers. Each record comes from a replay during this integration. Their hashes bind the provider, fixture, replay and declared qualification inputs. The table above identifies which routes executed the new INI fixture. The earlier modules also ran as regressions on representative host or guest routes. Hosted CI reruns the applicable matrices.
