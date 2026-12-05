# Hexadecimal decoder qualification · 5 December 2026

All nine consumer entries executed the shared decoder contract and a program using CRC, search, sort, PRNG and hex together. The [45 catalog rows](hex-five-modules.jsonl) cover five modules and nine consumers. The file contains one source-bound row per pair. The route counts below come from the actual runners. GitHub Actions reports its own results on [supplier PR #5](https://github.com/CrispStrobe/CrispLib/pull/5).

## Results

| Entry point | Executed checks |
| --- | --- |
| Host C | Clang compiled and ran the decoder and five-module caller in strict C89, C99 and C11. The block and pair APIs matched Python's `binascii.unhexlify` on all 65,536 pairs of octets. Tested 130 placements in shared storage and input lengths up to 65,536 on the host. |
| ACK Pascal, Modula-2 and BASIC | Standalone Pascal, C-backed Pascal, Modula-2 and ACK BASIC each ran the 18 common vectors on seven routes. Both Pascal providers also decoded every possible output byte on each route. The ACK BASIC test passed a wide integer whose low byte alone would have been accepted. |
| Five-module ACK programs | C, Modula-2, BASIC and three Pascal provider combinations ran on each of seven routes, for 42 executions. The target set was EM22 and EM44 under native and Wasm-hosted interpreters, emulated CP/M-80 and DOS86, and Linux i386 under QEMU. |
| Cowgol | Decoder-only and five-module applications passed on native Cgen, application Wasm and the seven ACK routes. Decoding 514 input characters yielded 257 bytes and preserved the following canary. |
| CrispBASIC and CrispLogo | Each passed a native interpreter, host C89 and C99 builds, Node/WASI, ACK EM22, EM44, Linux i386, CP/M-80, and a Chromium interpreter worker. Supplier patch replay and the pinned frontend PR revisions both passed. The restricted BASIC browser worker used the standalone BASIC digit-pair implementation. The CP/M fixtures reserved 4,096 stack bytes. |
| Brickwright JavaScript and Python | Supplier and installed configurations each ran 20 fresh offline Chromium workers. All 18 shared vectors, error cases, an output of 32,767 bytes and five-module composition passed. A fresh build matched both installed SDK copies. |

The new [input inventory](../../abi/qualification/crisp.hex.json) fingerprints the shared vectors, header and relevant binding files. Pascal, Modula-2 and BASIC use the [generated ACK declarations](../../abi/bindings/ack-v1.json). All 22 generated files matched the schema. Missing-provider tests exercise link refusal in the C-backed paths. The [language guide](../../docs/hex.md) lists each public entry point and its limits.

## Linked image growth

The direct C caller was linked three ways, then executed. Supplying the archive without referencing it produced an image identical to baseline on every route. Referencing the decoder produced the increases shown below. These are whole linked file sizes in bytes, including the call site.

| ACK target | Baseline | Unreferenced archive | Decoder called | Increase |
| --- | ---: | ---: | ---: | ---: |
| EM22 | 1,581 | 1,581 | 1,911 | 330 |
| EM44 | 1,803 | 1,803 | 2,149 | 346 |
| Linux i386 | 3,850 | 3,850 | 4,388 | 538 |
| CP/M-80 | 5,356 | 5,356 | 6,115 | 759 |
| DOS86 | 2,932 | 2,932 | 3,342 | 410 |

The Wasm-hosted EM interpreters executed the same EM22 and EM44 sizes. Brickwright's separate freestanding decoder Wasm was **554 bytes**, had zero imports and was built with a two-page memory maximum. The complete five-module worker SDK was 17,285 bytes. The C decoder uses no heap. Physical boards and peak runtime stack use remain outside these measurements.

## Downstream revisions

Each PR targets its repository's default branch and includes the prerequisite module changes missing there at intake. All three revisions can be fetched before merge.

| Consumer | Pull request | Tested revision |
| --- | --- | --- |
| CrispBASIC | [#97](https://github.com/CrispStrobe/crispbasic/pull/97) | [7133729](https://github.com/CrispStrobe/crispbasic/commit/7133729307837882e072a1a5130239d6bc156d82) |
| CrispLogo | [#40](https://github.com/CrispStrobe/CrispLogo/pull/40) | [202f241](https://github.com/CrispStrobe/CrispLogo/commit/202f241fe5fbfb675b0c892d21457aa42a71abe2) |
| Brickwright | [#2301](https://github.com/CrispStrobe/brickwright/pull/2301) | [739654c](https://github.com/CrispStrobe/brickwright/commit/739654c14e09fe407faa730684b1c1ac273b3a29) |

The CrispBASIC compact suite passed 35/35. CrispLogo's full serial CTest suite passed 85/85 after its timing benchmark exceeded its threshold during a concurrent run. Brickwright's console suite passed 3/3. The GitHub workflows pin the downstream revisions above for replay.

## Reproduction

```sh
python3 tools/test-hex-core.py
python3 tools/generate-ack-bindings.py --check
python3 tests/bindings/test-ack-procedures.py
python3 tests/catalog/test-coverage.py
python3 tools/check-catalog.py --require-all --evidence reports/2026-12-05/hex-five-modules.jsonl
```

The last command verifies the saved records against the checkout. To generate new records, export `CRISPLIB_EVIDENCE` to a fresh file and run the [C and worker](../../.github/workflows/crc16.yml), [ACK](../../.github/workflows/ack.yml), [Cowgol](../../.github/workflows/cowgol.yml) and [BASIC/Logo](../../.github/workflows/basic-logo.yml) replay commands. Each job verifies its required entries from its new records. The [ACK and Cowgol](../../docs/hex-ack-cowgol.md) and [BASIC and Logo](../../docs/hex-basic-logo.md) guides cover toolchain arguments and deployment choices.
