# CrispLib

**A portable, permissively licensed library SDK for multiple programming languages — from retrocomputers and microcontrollers to desktop and WebAssembly.**

CrispLib combines two complementary stacks in one project:

- **C libraries:** a strict C89-compatible core, richer C99/C11 providers, and a stable, C89-compatible public API with target-specific ABI adapters.
- **Pascal libraries:** genuine native procedural Pascal algorithms and modules, initially targeting classical Pascal and ACK, with optional C bindings and a path toward richer Pascal dialects.

The goal is to share mathematics, data structures, checksums, text and data formats, graphics, I/O and hardware drivers across C, Pascal, Cowgol, BBC BASIC, Logo, Modula-2 and other compatible languages. Small modules, explicit resource budgets and optional providers keep the SDK useful on memory-constrained machines without limiting larger applications.

CrispLib is designed to work with [ACK](https://github.com/CrispStrobe/ack), [Cowgol](https://github.com/CrispStrobe/cowgol), [CrispBASIC](https://github.com/CrispStrobe/crispbasic), [CrispLogo](https://github.com/CrispStrobe/pico-logo) and [Brickwright](https://github.com/CrispStrobe/brickwright). Intended routes include native applications, ACK EM, application Wasm, embedded firmware and simulated devices. Compatibility will be qualified separately for each language, target, ABI and runtime.

## Status

Planning stage. No library modules, packages or cross-language compatibility guarantees are claimed yet. See [PLAN.md](PLAN.md) for the architecture, library candidates, platform strategy, licensing policy, and scoped implementation tasks with acceptance criteria.

## Licensing

Original code is intended to be MIT-licensed. Third-party components must retain their own reviewed permissive licenses and notices. No copyleft or non-commercial dependencies in production distributions; external development/reference tools are assessed separately. See the licensing and provenance policy in the plan.

This is the new CrispLib project, separate from the former repository now named [CrispLibCat](https://github.com/CrispStrobe/CrispLibCat).
