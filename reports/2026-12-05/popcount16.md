# Population count qualification · 5 December 2026

All nine catalog entry points executed the two-octet population count. The host C oracle compared all 65,536 inputs with a literal nibble-count table in C89, C99 and C11 modes. A separate Pascal caller exercised the complete domain against each of the standalone Pascal and linked C providers on EM22 and EM44. On both machines, the maximum valid result was 16. The shared cases include negative and oversized arguments. The browser and Cowgol tests also exercise values that could wrap to a valid octet if narrowed too early. [API](../../docs/popcount16.md) · [Shared vectors](../../tests/vectors/popcount16.tsv)

| Consumer | Executed routes and composition |
| --- | --- |
| C | Host C89/C99/C11. On the host and in the ACK guest suite, fed the high and low octets of CRC-16 `0x29b1` to the library and obtained 7. |
| Pascal | Standalone P0, mixed and C-backed composition with CRC-16. Standalone and C-bound vector programs ran on native EM22/EM44, Linux i386, CP/M-80, DOS 8086 and both Wasm-hosted EM runners. |
| ACK Modula-2 and BASIC | All 19 vectors on the same seven runners. The combined programs used the two octets produced by CRC-16. BASIC also passed an input variable as the output. |
| Cowgol | Cgen native and application Wasm, native EM22/EM44, Linux i386, CP/M-80, DOS and both Wasm-hosted EM runners. Each ran the vector fixture and an application using the PRNG. The runner checks for the provider symbol when the provider is omitted. |
| CrispBASIC | BBCSDL native and Chromium, generated host C99 and compact C89, WASI, EM22/EM44, Linux i386 and CP/M-80. Starting the PRNG at 1 yielded 171. Counting octets 255 and 171 gave 13, which fed back into the PRNG to produce 2223. |
| CrispLogo | Native interpreter, both host C compilers, WASI, EM22/EM44, Linux i386 and CP/M-80. The standalone and CRC-enabled browser packages passed six worker cases in Chromium 151. The composed program used a count of 8 as CRC input and produced octets 96 and 248. |
| Brickwright JavaScript and Python | Chromium 151.0.7922.34 ran 44 fresh worker sessions with the installed SDK and 44 with the freshly built SDK injected into the original worker builders. The suites exercised every installed module. Both languages verified 7 for the CRC example, the public vectors, out-of-range integers and type errors. |

Standalone Pascal-P5 1.4 also compiled and ran all 19 shared cases on native EM44 and in disconnected Chromium. Editing the low octet from 177 to 176 changed the printed result from 7 to 6. The native and browser P-code hashes matched for each of the three programs. [P5 cases, hashes and replay](popcount16-p5.md)

## Consumer revisions

| Component | Replayed revision |
| --- | --- |
| CrispLib C and standalone Pascal providers and vectors | [4be00058](https://github.com/CrispStrobe/CrispLib/commit/4be00058368ce8a80db6fbce08118772c2b21779) |
| CrispBASIC | [71b57714](https://github.com/CrispStrobe/crispbasic/commit/71b577141b5ef0a12eb76ce01e2871f46b04e0c8) · [PR #112](https://github.com/CrispStrobe/crispbasic/pull/112) |
| CrispLogo | [0851fb1f](https://github.com/CrispStrobe/CrispLogo/commit/0851fb1f599cb08042507a1b2a90eb59e1ec8ebd) · [PR #64](https://github.com/CrispStrobe/CrispLogo/pull/64) |
| Brickwright | [df3e8a4d](https://github.com/CrispStrobe/brickwright/commit/df3e8a4d8d3c2452620d226e22b64eb559d20f9c) · [PR #2358](https://github.com/CrispStrobe/brickwright/pull/2358) |

Both installed Brickwright SDK copies matched the pinned compiler rebuild byte for byte. The whole generated JavaScript SDK has SHA-256 `5179e7de11622f84ce1a40e0e090aba514112810c08e4df2f438b1dcf86c9784`. The freestanding Wasm population-count module is 278 bytes and has no imports. The opt-in BASIC and Logo packages retain the CrispLib license.

## Direct C application cost

The archive check executed a baseline image, the same caller with the unreferenced archive available, and a caller exercising the provider. The unused archive preserved each baseline image byte for byte. Image differences include the calls and checks in the sample. The stack probe uses a separate application and measures the whole program on its exercised paths.

| Runner or target | Baseline and unused image | Calling image | Image increase | Stack baseline → calling |
| --- | ---: | ---: | ---: | ---: |
| EM22, native and Wasm-hosted | 1,645 B | 1,739 B | 94 B | 55 → 69 B on native EM |
| EM44, native and Wasm-hosted | 1,887 B | 1,983 B | 96 B | 99 → 127 B on native EM |
| Linux i386 | 3,938 B | 4,116 B | 178 B | — |
| CP/M-80 | 5,582 B | 5,777 B | 195 B | 20 → 36 B |
| DOS 8086 | 3,022 B | 3,144 B | 122 B | — |

## Reproduction

Run `python3 tools/test-popcount16-core.py` to replay the complete host oracle. With the repository's ACK setup, run `python3 tools/test-popcount16-domain.py --target em22 --target em44` to execute both complete Pascal comparisons. The [ACK workflow](../../.github/workflows/ack.yml) runs the foreign callers, missing-provider controls, mixed applications, target image and stack probes. The [Cowgol](../../.github/workflows/cowgol.yml), [BASIC and Logo](../../.github/workflows/basic-logo.yml) and [worker](../../.github/workflows/crc16.yml) workflows give the pinned checkout and build commands for the other consumers.

The [99 catalog records](popcount16-eleven-modules.jsonl) cover eleven modules and nine consumers. Records for earlier modules are reused only when every source, fixture, replay and listed dependency hash matches. Run `python3 tools/check-catalog.py --require-all --evidence reports/2026-12-05/popcount16-eleven-modules.jsonl`.

### Consumer integration checkpoint

After the original execution receipt above, Brickwright merged its current main into [the PR head `bdc50bbb`](https://github.com/CrispStrobe/brickwright/commit/bdc50bbbf563b6712b5a2d53dae050808ff3ec5b). The two SDK mirrors, production worker builder and session adapter are byte-identical to the originally tested revision; the three Wasm modules already installed on main are preserved exactly. The merged console regression retains both sort and population-count cases. The worker workflow now pins this resolved revision for a fresh matching rebuild and offline JavaScript/Skulpt replay. That new CI execution is not yet a completed qualification receipt.
