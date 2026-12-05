# Bounded jsmn qualification

The sixth CrispLib module tokenizes short ASCII documents and exposes type, source offsets and direct child counts. The same admitted C implementation runs in the nine catalog consumers. C additionally exposes a caller-owned output table. With `{"names":["Ada"]}`, the JavaScript and Python workers both read token 3's span and extracted `Ada` from the original text. [API and limits](../../docs/json.md) · [SPDX inventory](../../licenses/jsmn.spdx.json) · [Source provenance](../../vendor/jsmn/provenance.json)

## Executed coverage

| Consumer or test | Program, route and evidence |
| --- | --- |
| Host C | Clang 19.1.7 compiled and ran JSON-only and six-module applications in C89, C99 and C11 modes. In the composed application a string selected from JSON provides the hexadecimal seed for PRNG, sort, search and CRC. Twenty-seven shared vectors cover the bounded profile. Independently constructed documents check every kind, source span and child count, plus 6,591 document/capacity combinations with output canaries. The freestanding object had no undefined symbols. [C replay](../../tools/test-json-core.py) |
| ACK Pascal, Modula-2, BASIC | Each ran the shared vectors and language-specific field/error checks on native EM22 and EM44, Wasm-hosted EM22 and EM44, Linux i386, CP/M-80 and DOS86. Missing-provider links failed on the EM22 checks. Five six-module applications ran on each target, covering C, Modula-2, BASIC, C-backed Pascal and mixed-provider Pascal. Standalone Pascal also ran its five original modules. [ACK evidence and commands](../../docs/json-ack-cowgol.md) |
| Cowgol | Native Cgen with alignment sanitization, application Wasm and all seven ACK routes executed both the JSON fixture and the six-module program. The fixtures checked the nested string's span, missing fields, signed errors and composition. [Cowgol replay](../../tools/test-json-cowgol.py) |
| CrispBASIC and CrispLogo | Per language, the interpreter, rich C99 and compact C89 executables, Node/WASI, ACK EM22, EM44, Linux i386, CP/M-80 and a Chromium worker execute the tokenizer. The restricted BASIC browser interpreter uses the statically linked provider. The CP/M applications use the existing per-application 4,096-byte stack setup. [Frontend examples and installed packages](../../docs/json-basic-logo.md) · [Frontend replay](../../tools/test-json-basic-logo.py) |
| Brickwright JavaScript and Python | The supplier SDK and installed SDK each ran 24 fresh offline Chromium sessions. The two installed SDK copies matched a fresh build byte for byte. The six-module SDK is 24,161 bytes, including JavaScript, Python bindings and notices. The tokenizer Wasm is 1,954 bytes and has zero imports and one fixed 64 KiB memory page. [Worker API and reproduction](../../docs/brickwright.md) · [Browser replay](../../tools/test-brickwright.mjs) |

## Browser delivery and repeated runs

CrispBASIC built the restricted Wasm interpreter with the C provider, then staged the normal release and made a single-file offline HTML bundle. Both contained the exact CrispLib and upstream jsmn notices. Three successive BASIC programs in one BBCSDL process checked that a new program could neither read the preceding program's tokens nor finish its partially staged text. The downstream release suite passed 22 tests.

CrispLogo built and verified the offline archive, extracted it, verified the relocated directory and executed its worker in Chromium. The stock package contained 23 members. The JSON-only and six-module packages each contained 25, including the two additional MIT notices. Nineteen packaging tests passed on each of the three real builds. A JSON-plus-sort build also qualified. Four evaluations within one host session tested the staged-document reset. The native CTest suite passed 85 tests.

For Brickwright, the installed Node console suite passed all three tests. The pinned worker integration also ran with the browser offline, in separate JavaScript and Skulpt sessions, and rebuilt the installed SDK from its C sources before comparing both copies byte for byte. [Installed frontend replay](../../tools/test-json-basic-logo.py) · [Installed worker replay](../../tools/test-brickwright.mjs)

## Resource measurements

Each ACK direct C measurement executed a baseline, an unreferenced archive build and a build that counted tokens and inspected a field. The unreferenced archive left the entire image byte-identical to baseline. The deltas include the caller and linked provider along with any additional runtime code. The native and Wasm EM runners executed the same guest image for each of the two machine models.

| Target | Baseline and unused archive | Count and inspect | Increase |
| --- | ---: | ---: | ---: |
| EM22 | 1,581 B | 3,423 B | 1,842 B |
| EM44 | 1,803 B | 3,893 B | 2,090 B |
| Linux i386 | 3,842 B | 7,172 B | 3,330 B |
| CP/M-80 | 5,346 B | 9,080 B | 3,734 B |
| DOS86 | 2,924 B | 5,180 B | 2,256 B |

The separate layout probe measured four bytes per caller-visible token on all tested ABIs. The internal 12-token array uses 96 bytes on EM22, CP/M-80 and DOS86, and 192 bytes on EM44, i386 and the x86-64 host. The parser record adds six or twelve bytes respectively. Peak stack, including return addresses and the language adapter, remains an open measurement. [Archive replay](../../tools/measure-json-ack.py) · [Layout probe](../../tests/json-c/layout.c)

## Portability and grammar

The checked Pascal startup exposed an empty-input conversion trap in the admitted upstream revision. jsmn subtracts one from an unsigned token index to obtain its signed −1 sentinel. The provider bounds that index at 12. Converting it to signed `int` before the subtraction gives the intended result on both EM22 and EM44. The source receipt records all six substitutions. The host replay reverses them and matches the original upstream SHA-256, as well as verifying the unmodified MIT license. [Qualified header](../../vendor/jsmn/jsmn.h) · [Audit](../../licenses/README.md)

A token count is insufficient to determine whether a document satisfies the full JSON grammar. For example, `[truth]` tokenizes into an array and one primitive, and a top-level `42` needs a delimiter before jsmn completes it. These results, unsupported bytes, nesting, capacity, empty input and malformed quotes have shared expected values across the language bindings. [27 common vectors](../../tests/vectors/json.tsv)

## Reproduction

The source-bound catalog receipt is [json-six-modules.jsonl](json-six-modules.jsonl). Each line represents an executed module and consumer. The route counts and separate packaging checks are described above. Reproduce the host and catalog checks from the SDK root with the following commands.

```sh
CC=clang python3 tools/test-json-core.py
python3 tools/generate-ack-bindings.py --check
python3 tools/check-catalog.py --require-all --evidence reports/2026-12-05/json-six-modules.jsonl
```

The four GitHub workflows prepare pinned toolchains and run independent replays for [C and Brickwright](../../.github/workflows/crc16.yml), [ACK](../../.github/workflows/ack.yml), [Cowgol](../../.github/workflows/cowgol.yml), and [BASIC and Logo](../../.github/workflows/basic-logo.yml). Local results describe execution on development hosts, emulators and browser workers. GitHub reports the live status of each PR separately.

| Repository | Integration |
| --- | --- |
| CrispLib | [Supplier PR #6](https://github.com/CrispStrobe/CrispLib/pull/6), based on [hex decoder PR #5](https://github.com/CrispStrobe/CrispLib/pull/5) |
| CrispBASIC | [Frontend and Wasm PR #98](https://github.com/CrispStrobe/crispbasic/pull/98), revision [08fc8458](https://github.com/CrispStrobe/crispbasic/commit/08fc845839ec54779753560eea2d33f7e530b5e9) |
| CrispLogo | [Compiler, interpreter and browser PR #41](https://github.com/CrispStrobe/CrispLogo/pull/41), revision [f1f14810](https://github.com/CrispStrobe/CrispLogo/commit/f1f14810281800cf052ed12cd3cc493911e17af7) |
| Brickwright | [Installed worker PR #2304](https://github.com/CrispStrobe/brickwright/pull/2304), revision [7087be80](https://github.com/CrispStrobe/brickwright/commit/7087be80448fdd8f6658e7197be5462d5b184056) |
