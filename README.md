# CrispLib

**A portable, permissively licensed library SDK for multiple programming languages — from retrocomputers and microcontrollers to desktop and WebAssembly.**

CrispLib combines two complementary stacks in one project:

- **C libraries:** a strict C89-compatible core, richer C99/C11 providers, and a stable, C89-compatible public API with target-specific ABI adapters.
- **Pascal libraries:** genuine native procedural Pascal algorithms and modules, initially targeting classical Pascal and ACK, with optional C bindings and a path toward richer Pascal dialects.

The goal is to share mathematics, data structures, checksums, text and data formats, graphics, I/O and hardware drivers across C, Pascal, Cowgol, BBC BASIC, Logo, Modula-2 and other compatible languages. Small modules, explicit resource budgets and optional providers keep the SDK useful on memory-constrained machines without limiting larger applications.

CrispLib is designed to work with [ACK](https://github.com/CrispStrobe/ack), [Cowgol](https://github.com/CrispStrobe/cowgol), [CrispBASIC](https://github.com/CrispStrobe/crispbasic), [CrispLogo](https://github.com/CrispStrobe/CrispLogo) and [Brickwright](https://github.com/CrispStrobe/brickwright). Intended routes include native applications, ACK EM, application Wasm, embedded firmware and simulated devices. Compatibility will be qualified separately for each language, target, ABI and runtime.

## Status

All five modules run in C, Pascal, Modula-2, ACK BASIC, Cowgol, CrispBASIC, CrispLogo and Brickwright’s JavaScript and Python consoles.

| Module | Example | Where to start |
| --- | --- | --- |
| CRC-16/CCITT-FALSE | The ASCII bytes of `123456789` produce `0x29b1`. The C API supports both streaming and bounded buffers. | [CRC-16 API](docs/crc16.md) |
| Signed 16-bit lower-bound search | In `[-9, -2, -2, 7]`, searching for `-2` returns position 1 and a hit. Searching for `3` returns position 3 and a miss. Positions start at zero. | [Search API and frontend examples](docs/search.md) |
| Signed 16-bit range sort | Sorting indices `[1, 5)` in `[90, 4, -2, 4, 1, -90]` gives `[90, -2, 1, 4, 4, -90]`. | [Sort API and resource costs](docs/sort.md) |
| Explicit-state pseudorandom generator | Starting at 1 yields 171, 29241, 5826 and 27638. The caller can save and restore any position in the 30,268-state cycle. | [PRNG API and all nine language calls](docs/prng.md) |
| Hexadecimal byte decoding | Decode `00aFff` into three bytes (0, 175 and 255) in caller-owned storage. Malformed text or insufficient capacity preserves the destination. | [Hex API and calls in all nine consumers](docs/hex.md) |

The C providers compile as C89. Pascal also has an independent implementation of each algorithm. The restricted BBC BASIC browser interpreter runs BASIC source. Brickwright’s JavaScript and Skulpt workers load the C providers as freestanding Wasm and run offline.

| Consumer | CRC-16 | Signed search | Signed sort |
| --- | --- | --- | --- |
| ACK Pascal, Modula-2 and BASIC | [Programs and target matrix](docs/ack-crc16.md) | [Calling conventions and measured images](docs/ack-search.md) | [Writable arrays and standalone Pascal](docs/sort-ack-cowgol.md) |
| Cowgol | [Cgen and EM bindings](docs/cowgol.md) | [Array and slice examples](docs/search-cowgol.md) | [Mutable buffers and slices](docs/sort-ack-cowgol.md#cowgol) |
| CrispBASIC and CrispLogo | [Compiler and interpreter adapters](docs/basic-logo.md) | [Array and reader interfaces, CP/M limits](docs/search-basic-logo.md) | [Array and list routines](docs/sort-basic-logo.md) |
| Brickwright JavaScript and Python | [Offline worker SDK](docs/brickwright.md) | [Arguments, results and memory budget](docs/search.md#browser-memory-and-cost) | [Sorting in place](docs/brickwright.md#sorting-in-place) |

The [catalog](abi/modules) identifies one executable fixture and replay per module and consumer. CI compares their source hashes with records written by the replays. The PRNG and decoder records also fingerprint their headers, vectors, adapters and replay helpers. The [five-module report](reports/2026-12-05/hex.md) links the 45 catalog records, the three downstream revisions and the commands for reproducing the checks. The [development plan](PLAN.md) tracks the remaining resource and third-party admission work.

### Editable Pascal checksum on ACK EM44

Build the [standalone Pascal package](reports/2026-12-05/pascal-em44-package.md) with `python3 tools/build-pascal-crc.py standalone.zip`, or build the [C89 provider package](reports/2026-12-05/pascal-em44-c89-package.md) with `python3 tools/build-pascal-crc.py --provider c89 linked.zip`. Both archives include an editable `checksum.p` and a map back to the supplier sources. The second archive also contains the C implementation, Pascal calling adapter and compiler request. Both print `10673` for `123456789` and `14736` after changing the final digit to `8`. Brickwright's [standalone editor integration](https://github.com/CrispStrobe/brickwright/pull/2318) uses the first package. The [C89 editor integration](https://github.com/CrispStrobe/brickwright/pull/2322) uses the second package when the installed ACK compiler advertises EM44 Pascal C provider v1.

List the qualified Pascal routes in stable ID order with `python3 tools/pascal_routes.py`. The [supplier index](abi/pascal-routes.json) identifies the native compiler, both execution hosts and the expected image for each provider. Verify a fresh native build against the index and replay it on both interpreters with `python3 tests/pascal/test-em44-package.py --ack "$ACKDIR" --em-package "$CRISP_EM_PACKAGE"`.

## Licensing

Original CrispLib code is [MIT-licensed](LICENSE). The [CrispBASIC patch](bindings/basic/LICENSE.frontend) retains its BSD-3-Clause notice and the [CrispLogo patch](bindings/logo/LICENSE.frontend) retains its MIT notice. Third-party components must retain their own reviewed permissive licenses and notices. No copyleft or non-commercial dependencies in production distributions; external development/reference tools are assessed separately. See the licensing and provenance policy in the plan.

This is the new CrispLib project, separate from the former repository now named [CrispLibCat](https://github.com/CrispStrobe/CrispLibCat).
