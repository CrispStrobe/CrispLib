# Canonical Base64 encoder qualification

All nine catalog consumers executed the bounded encoder. In each language, a composed program also encoded bytes, decoded the resulting text with the existing strict decoder, and used the recovered data. The C and standalone Pascal implementations were checked against independently specified encoded strings. [Contract and public calls](../../docs/base64_encode.md) · [Shared vectors](../../tests/vectors/base64_encode.tsv)

## Execution coverage

| Consumer | Executed coverage |
| --- | --- |
| C | Clang C89, C99 and C11 ran the direct fixture and the ten-module application. The application encodes an INI request, checks its exact Base64 text, decodes it and uses the values with CRC, INI, JSON, hex, PRNG, search, sort and Q8.8. The freestanding encoder object has zero undefined symbols. |
| Pascal | Standalone classical Pascal and Pascal calling the C provider passed the 19 shared vectors and every single-octet input on native EM22/EM44, Wasm-hosted EM22/EM44, Linux i386, CP/M-80 and DOS86. Composed applications exercised eight standalone Pascal providers and the ten-module C-backed and mixed-provider profiles. |
| ACK Modula-2 and ACK BASIC | Both languages ran the vector suite and the ten-module application on those seven guest routes. The BASIC adapter validated octet conversion, partial overlaps and adjacent buffers. Omitting the provider from the foreign-language links produced the expected missing-symbol failures. |
| Cowgol | Native Cgen with alignment checking, application Wasm under Node and all seven ACK guest routes executed the single-module and ten-module applications. A 258-byte input produced 344 ASCII bytes with the guard byte intact. |
| CrispBASIC and CrispLogo | Each language passed 21 single-module programs on eight routes: its interpreter, generated host C99 and compact C89, Node/WASI, EM22, EM44, Linux i386 and CP/M-80. That is 168 checks per language. The ten-module programs passed on the same eight routes for both languages. They feed the emitted characters to the decoder and use the recovered byte as a hex digit to produce 175. The packaged interpreters passed another 45 real Chromium runs between them, bringing the two frontends to 397 successful program runs. The standalone vectors, staging limits and examples passed in both languages, as did each ten-module composition. Logo also checked an invalid word argument. |
| Brickwright JavaScript and Python | Both the source build and deployed SDK passed 40 fresh offline Chromium workers each, twice per language and module. The encoders returned the 15 successful shared outputs, preserved input, accepted 49,149 bytes and refused 49,150. Both languages encoded JSON bytes, decoded them and consumed the result with the other modules. |

The C host replay checked all 65,792 one- and two-byte inputs against Python’s standard encoder, larger binary payloads through 65,536 bytes, and 1,001 placements of overlapping, adjacent and disjoint buffers. The 19 shared cases include literal known encodings, spare and short capacities, embedded NUL, high octets and both padding tails. The C API tests also check null pointers, status precedence, unchanged buffers after failures and untouched suffixes.

## Resource costs

| Guest | Image growth with encoder | Direct C application stack, baseline → with encoder |
| --- | ---: | --- |
| EM22 | 502 bytes | 55 → 103 bytes |
| EM44 | 512 bytes | 99 → 191 bytes |
| Linux i386 | 692 bytes | |
| CP/M-80 | 1,061 bytes | 22 → 60 bytes |
| DOS86 | 584 bytes | |

The unused encoder archive produced a byte-identical baseline on all seven guest routes. Putting both codecs in one archive also produced byte-identical decoder-only and encoder-only applications compared with their corresponding single-member archives. The direct stack fixture stores its input/output buffer in static storage and exercises short capacity, partial overlap and a successful in-place call. A separate EM22 program supplies a valid 49,150-byte input object and a guarded one-byte destination. At lengths 49,149 and 49,150 it returns the expected capacity failure, zero count and intact guard. The host and Brickwright fixtures exercise successful full-size output. [ACK measurements and commands](../../docs/base64_encode-ack-cowgol.md)

The dedicated Brickwright encoder occupies 686 bytes of freestanding Wasm and has no imports. The entire ten-module SDK, including JavaScript and Skulpt bindings, is 37,444 bytes. Both the installed-package replay using a fresh Emscripten 4.0.23 build and the independent LLVM 19 replay produced the same 20 worker records. The two installed copies have SHA-256 `9c64b0c9946d3b87d3c09a4f20d8d03e1a0d3e953799aa79c59d1a6c45380f01`. [Offline worker tests and build details](../../docs/brickwright.md)

## GitHub revisions

| Repository | Pull request | Qualified revision |
| --- | --- | --- |
| CrispLib | [#11](https://github.com/CrispStrobe/CrispLib/pull/11) | Builds on the [decoder](https://github.com/CrispStrobe/CrispLib/commit/984a363143b37ca5b3e2d7c8deb73117e5cd98b2). |
| CrispBASIC | [#104](https://github.com/CrispStrobe/crispbasic/pull/104) | [7ca60aaa](https://github.com/CrispStrobe/crispbasic/commit/7ca60aaa5bf0ae04d8dd93367c6d33f2a657352c) |
| CrispLogo | [#47](https://github.com/CrispStrobe/CrispLogo/pull/47) | [8bdcfcfb](https://github.com/CrispStrobe/CrispLogo/commit/8bdcfcfb100add84c939ed7317291dfa3c011359) |
| Brickwright | [#2315](https://github.com/CrispStrobe/brickwright/pull/2315) | [25f4a8be](https://github.com/CrispStrobe/brickwright/commit/25f4a8be75c6f19d2a3abe4f1da577d83598a4ab) |

## Reproduction

The [90 catalog records](base64_encode-ten-modules.jsonl) cover ten modules and nine consumers. All nine encoder records come from new runs. For older modules, the assembled file uses fresh executions for every changed fingerprint and retains prior successful rows where the recorded source inputs still match. The workflows build and execute their own test programs and require fresh records for each applicable consumer.

```sh
CC=clang python3 tools/test-base64_encode-core.py
python3 tools/generate-ack-bindings.py --check
python3 tools/check-catalog.py --require-all --evidence reports/2026-12-05/base64_encode-ten-modules.jsonl
```

[ACK workflow](../../.github/workflows/ack.yml) · [Cowgol workflow](../../.github/workflows/cowgol.yml) · [BASIC and Logo workflow](../../.github/workflows/basic-logo.yml) · [C and Brickwright workflow](../../.github/workflows/crc16.yml)
