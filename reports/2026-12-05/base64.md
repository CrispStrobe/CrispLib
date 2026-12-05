# Base64 consumer qualification

The strict, padded Base64 decoder passed the same 31 vectors through nine language consumers. Each consumer also ran a program that passed decoded bytes to another CrispLib operation. The [API guide](../../docs/base64.md) gives the calling conventions, error precedence and limits.

## Executions

| Consumer | Executed paths and checks |
| --- | --- |
| C | Strict Clang C89, C99 and C11 builds ran the direct API and a nine-module application. The latter decodes an INI request, checks its CRC, reads JSON, decodes a hexadecimal seed, generates and sorts samples, searches, applies Q8.8 multiplication and checks the final CRC. That application also ran on seven ACK guest routes. The freestanding host object had no unresolved symbols. |
| ACK Pascal | Independent Pascal and C-backed Pascal executed on native EM22/EM44, Wasm-hosted EM22/EM44, Linux i386, CP/M-80 and DOS86. The Pascal fixture classified every alphabet character and tail-bit pattern. The composed program ran with seven standalone Pascal providers, nine C-backed providers, and a mixture of Pascal and C providers. |
| ACK Modula-2 and ACK BASIC | Both ran their buffer adapters and composed programs on the same seven routes. BASIC also checked its integer-array conversion and partial overlap in both directions. Removing the C provider from the foreign-language builds failed the link on EM22 and CP/M-80. |
| Cowgol | The caller-buffer API ran in native Cgen, application Wasm under Node and the seven ACK guest routes. A 344-character input produced 258 bytes. The single-module and nine-module programs included missing-provider link checks. |
| CrispBASIC and CrispLogo | The installed frontends ran the shared cases in the native interpreters, generated C99 and compact C89 host applications, Node/WASI, compact EM22 and EM44, Linux i386, CP/M-80, and packaged Chromium interpreters. A composed example decodes `QQ==` and uses its byte `A` with the existing hex API to produce 175. The compact Logo program calls the scalar sort and search primitives so the nine-module application fits CP/M-80. The generated CP/M programs use the existing 4 KiB stack profile. |
| Brickwright JavaScript and Skulpt Python | Both the fresh supplier SDK and the installed Code-tab package passed 36 fresh offline Chromium worker runs per configuration, 18 in each language. Reading `AID/` from an INI value, decoding it, then computing CRC-16 yielded 51700. The package and overlay SDK copies matched a fresh build byte-for-byte. |

The C oracle checked all **65,792** possible one- or two-byte payloads, every input octet in every quartet position, and 429 relative placements of the two buffers. It independently decodes using Python's standard library and requires the canonical encoding on re-encode. Fixed vectors cover invalid padding, short output, malformed input even with zero capacity, and binary output with NUL. The C ABI tests also check null arguments, write counts and untouched destination bytes.

## Resource costs

| Guest | Added image bytes when called | Direct C stack, baseline → called |
| --- | ---: | --- |
| EM22 | 628 | 55 → 105 bytes |
| EM44 | 636 | 99 → 195 bytes |
| Linux i386 | 842 | |
| CP/M-80 | 1,273 | 22 → 62 bytes |
| DOS86 | 762 | |

The unused archive produced a byte-identical baseline on all seven guest routes. The stack fixture puts the buffers in static storage and exercises success, invalid padding, insufficient capacity and partial overlap. EM figures are the minimum passing interpreter limits. The CP/M figure is the observed peak for this direct application using the stock 512-byte stack reservation. The adapters, interpreters and application fixtures have their own storage costs. [ACK commands, baselines and probe details](../../docs/base64-ack-cowgol.md)

The Brickwright Base64 Wasm module occupies 797 bytes, imports no functions, and uses one 64 KiB memory page initially with a two-page limit. The complete nine-module SDK is 34,255 bytes with SHA-256 `974422aa3d16223e1bb4bc364a80ce8fb309c5db41c3311987dd4746b6578c00`. [Worker build and installation](../../docs/brickwright.md)

## GitHub revisions

| Repository | Pull request | Source used for qualification |
| --- | --- | --- |
| CrispLib | [#10](https://github.com/CrispStrobe/CrispLib/pull/10) | Builds on the [Q8.8 supplier revision](https://github.com/CrispStrobe/CrispLib/commit/20561f6909236f734c7b471720b226536dac4146). |
| CrispBASIC | [#103](https://github.com/CrispStrobe/crispbasic/pull/103) | [3a84c787](https://github.com/CrispStrobe/crispbasic/commit/3a84c78753621e7b6ca5b36b6c3b765df701661e) |
| CrispLogo | [#46](https://github.com/CrispStrobe/CrispLogo/pull/46) | [72b02451](https://github.com/CrispStrobe/CrispLogo/commit/72b024514a4e7f489b3adeb8b9e43121f34939bd) |
| Brickwright | [#2313](https://github.com/CrispStrobe/brickwright/pull/2313) | [e544e1c1](https://github.com/CrispStrobe/brickwright/commit/e544e1c15e9f9e0d638e01009bf9f9f056f9c084) |

## Reproduction

Run these commands from the supplier repository. The [81 qualification records](base64-nine-modules.jsonl) contain one source-bound success record per module and consumer. All nine Base64 rows were produced by fresh executions. For the earlier eight modules, the C, ACK, Cowgol and Brickwright replays ran again. Sixteen BASIC and Logo rows retain the previous executions after their complete recorded fingerprints were checked against this revision. The per-language workflows run the compilers, target programs and workers and collect fresh records.

```sh
CC=clang python3 tools/test-base64-core.py
python3 tools/generate-ack-bindings.py --check
python3 tools/check-catalog.py --require-all --evidence reports/2026-12-05/base64-nine-modules.jsonl
```

[ACK workflow](../../.github/workflows/ack.yml) · [Cowgol workflow](../../.github/workflows/cowgol.yml) · [BASIC and Logo workflow](../../.github/workflows/basic-logo.yml) · [C and Brickwright workflow](../../.github/workflows/crc16.yml)
