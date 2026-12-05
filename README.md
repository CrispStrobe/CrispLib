# CrispLib

**A portable, permissively licensed library SDK for multiple programming languages — from retrocomputers and microcontrollers to desktop and WebAssembly.**

CrispLib combines two complementary stacks in one project:

- **C libraries:** a strict C89-compatible core, richer C99/C11 providers, and a stable, C89-compatible public API with target-specific ABI adapters.
- **Pascal libraries:** genuine native procedural Pascal algorithms and modules, initially targeting classical Pascal and ACK, with optional C bindings and a path toward richer Pascal dialects.

The goal is to share mathematics, data structures, checksums, text and data formats, graphics, I/O and hardware drivers across C, Pascal, Cowgol, BBC BASIC, Logo, Modula-2 and other compatible languages. Small modules, explicit resource budgets and optional providers keep the SDK useful on memory-constrained machines without limiting larger applications.

CrispLib is designed to work with [ACK](https://github.com/CrispStrobe/ack), [Cowgol](https://github.com/CrispStrobe/cowgol), [CrispBASIC](https://github.com/CrispStrobe/crispbasic), [CrispLogo](https://github.com/CrispStrobe/CrispLogo) and [Brickwright](https://github.com/CrispStrobe/brickwright). Intended routes include native applications, ACK EM, application Wasm, embedded firmware and simulated devices. Compatibility will be qualified separately for each language, target, ABI and runtime.

## Status

The implemented modules are **CRC-16/CCITT-FALSE** and **signed 16-bit lower-bound search**. Search returns the first matching index or the insertion position and an explicit found flag. See the [search API and frontend guide](docs/search.md).

For CRC-16, its C89 implementation has been called by C, Pascal, Modula-2, ACK BASIC, Cowgol, CrispBASIC, CrispLogo and Brickwright's JavaScript and Python workers. The standalone Pascal library implements the same checksum independently. The restricted BBC BASIC browser interpreter uses a small BASIC routine with the same interface. Both return `0x29b1` for the ASCII bytes of `123456789`.

| Start here | What you can run |
| --- | --- |
| [Module and C API](docs/crc16.md) | Compile the single C source, stream input one byte at a time, or checksum a bounded buffer. |
| [Pascal, Modula-2 and ACK BASIC](docs/ack-crc16.md) | Build real language programs for EM22, EM44, i386, CP/M or DOS. |
| [Cowgol](docs/cowgol.md) | Use the SDK's native C generator or a model-specific EM binding, including Wasm and retro runs. |
| [CrispBASIC and CrispLogo](docs/basic-logo.md) | Enable the frontend adapter and run the same program through the rich or compact compiler and host interpreter. |
| [Brickwright](docs/brickwright.md) | Embed the same C provider in the offline JavaScript and Skulpt console workers. |

The [module descriptor](abi/modules/crc16.json) points to an executable fixture and replay for each consumer. CI compares those entries with source, fixture and replay hashes recorded after execution. A new descriptor needs its own successful runs for all nine consumers. The [execution record](reports/2026-12-05/README.md) covers the tested routes. The [plan](PLAN.md) records the remaining SDK, platform and packaging work.

## Licensing

Original CrispLib code is [MIT-licensed](LICENSE). The [CrispBASIC patch](bindings/basic/LICENSE.frontend) retains its BSD-3-Clause notice and the [CrispLogo patch](bindings/logo/LICENSE.frontend) retains its MIT notice. Third-party components must retain their own reviewed permissive licenses and notices. No copyleft or non-commercial dependencies in production distributions; external development/reference tools are assessed separately. See the licensing and provenance policy in the plan.

This is the new CrispLib project, separate from the former repository now named [CrispLibCat](https://github.com/CrispStrobe/CrispLibCat).
