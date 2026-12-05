# CrispLib — shared portable libraries and Pascal SDK

**Status, 5 December 2026.** The [SDK catalog](abi/modules) adds CRC-8/SMBUS, Gregorian month lengths, a 15-bit integer GCD, lowercase hexadecimal output and a 16-bit population count across all nine consumers, each with an independent classical Pascal provider. The execution reports cover the exhaustive CRC-8 transitions, the Base64 encoder overflow boundary, measured stack costs on CP/M, the legacy link costs and resource limits, the hexadecimal encoder's target costs and capacity limits, and the exhaustive population-count comparisons. SDK release and physical-hardware milestones remain open. [CRC-8](reports/2026-12-05/crc8.md) · [Calendar](reports/2026-12-05/calendar.md) · [GCD](reports/2026-12-05/gcd.md) · [Hexadecimal encoding](reports/2026-12-05/hex_encode.md) · [Population count](reports/2026-12-05/popcount16.md) · [Base64 encoding](reports/2026-12-05/base64_encode.md)

## 1. Purpose and scope

CrispLib is a modular, permissively licensed library SDK for classical Pascal, C, Cowgol, BBC BASIC (CrispBASIC), Logo (CrispLogo), ACK Modula-2 and ACK BASIC. Brickwright’s JavaScript and Python consoles also consume the portable C modules. It should serve retrocomputers, embedded controllers, desktop applications, WebAssembly and Brickwright's simulated machines without forcing every platform to include a large runtime.

There are two equally important implementation tracks in **one repository**:

- **CrispLib C:** reusable C libraries with a C89-compatible public interface, a strictly C89 portable core, richer C99/C11 providers and language-specific adapters. Compile and link once per compatible target; share the sources and ABI across languages.
- **CrispLib Pascal:** genuine native Pascal algorithms and reusable modules, initially compatible with a carefully verified classical Pascal subset, growing toward modular and richer Pascal dialects. This stack may optionally consume CrispLib C but must retain a useful standalone Pascal-only core. Native implementations are valuable for education, compiler qualification and targets where C interoperation is unavailable.

Both tracks share behavioral specifications, independent reference vectors, capability metadata, resource budgets and release manifests. Do not duplicate every third-party algorithm just to obtain two implementations. Duplicate small foundational algorithms when that produces an independently useful Pascal core or a meaningful cross-language oracle. Use independent known-answer vectors rather than accepting agreement between two potentially erroneous implementations as proof.

### Goals

- Provide consistent, idiomatic APIs in each language, including small hardware and educational programs.
- Reuse permissive algorithms, not GPL/LGPL/MPL production code or non-commercial assets.
- Retain small executable and RAM footprints through opt-in modules and bounded workspace; support deterministic no-heap profiles.
- Avoid requiring ACK to become a full C99 compiler before libraries can be useful.
- Preserve the existing rich C99/C11 compiler and interpreter routes for CrispBASIC and CrispLogo, plus Cowgol's independent native and C-generation routes.
- Make portable algorithms and hardware APIs work in native applications, ACK EM and browser/Brickwright contexts when independently qualified.
- Supply SDK metadata usable by build systems, IDE autocomplete, documentation, package installation and debugger/source mapping.

### Non-goals

No claim of a universal binary ABI, full Delphi/FPC compatibility, full C99 compliance in ACK, blanket portability of third-party libraries, or identical memory/float behavior on every CPU. Do not reimplement libc, every board SDK, every Pascal library or a general package registry as a prerequisite. Do not migrate the former CrispLibCat code/history into this repository simply because the old name is available.

## 2. Coordination with existing toolchains

Read current plans and reconcile recent branches/PRs before each implementation increment. Do not replace established task IDs or qualified artifacts.

| Project | Existing foundation to reuse | Responsibility |
| --- | --- | --- |
| [ACK](https://github.com/CrispStrobe/ack/blob/main/PLAN.md) | ANSI C / Pascal / Modula-2 / ACK BASIC; EM backends and model work; native and Wasm compiler packaging | Frontend features, EM/object/linker contracts, startup and ABI, Pascal module support, C89 and incremental C99 support |
| [Shared ACK roadmap](https://github.com/CrispStrobe/ack/blob/main/doc/SHARED-TOOLCHAIN-ROADMAP.md) | SC01 data models, SC02 shared services, EM01/EM06 external and mixed-language interoperation, W64 tasks | Canonical cross-toolchain coordination; link CrispLib milestones rather than independently redefine these contracts |
| [CrispBASIC](https://github.com/CrispStrobe/crispbasic/blob/main/docs/ack-em-roadmap.md) | Rich C99, compact C89 bridge, EM44 and EM22 pilots; board and application routes | BBC BASIC parser/compiler/interpreter semantics, generated wrappers, runtime and platform qualification |
| [CrispLogo / pico-logo](https://github.com/CrispStrobe/CrispLogo/blob/main/PLAN.md) | C11 host interpreter, C99 compiled route, CL12 compact C89 route | Logo primitives and compiled/interpreted adapter parity, bounded strings/lists, turtle and board services |
| [CrispLogo compact qualification](https://github.com/CrispStrobe/CrispLogo/blob/main/docs/qualification/2026-12-04-compact.md) | Measured EM22, EM44, Linux i386 and CP/M-80 executions | Reuse the qualified external-EM route and capacity methodology |
| [Cowgol](https://github.com/CrispStrobe/cowgol/blob/master/doc/ack-em-roadmap.md) | Direct EM22/EM44, native backends, Cgen, C-call wrappers | Native and EM adapters, workspace calling conventions, reachability and ABI proof |
| [Brickwright](https://github.com/CrispStrobe/brickwright) | Multi-language Code/IDE and board simulation | Consumer integration, offline package manager, simulation/HAL adapters, source-level debugging |

CrispLib owns library interfaces, sources, binding generation, SDK manifests and per-library tests. The compiler repositories own their lowering, syntax, runtime adapters and target releases. Consumer pins are updated only after supplier qualification. CrispLib task IDs CLIB01–CLIB18 below deliberately differ from CrispLogo's CLxx IDs and existing SC/EM/W64 IDs. Link to these tasks from the other repositories in scoped follow-up PRs; do not silently edit or duplicate their roadmaps.

## 3. Architecture

```text
          Pascal-native library (optional C interop)
             |                      |
    Pascal frontend                 v
             |         Stable library API / semantic schema
             |                      |
  Pascal   C   Cowgol   BASIC   Logo   Modula-2   ACK BASIC
     \     |     |       |      |       |          /
      language-specific checked wrappers / compiler lowering
                             |
              target-specific ABI + runtime contract
                             |
         C89 core | portable C89/C99 | extended C99/C11
                             |
          algorithms + opt-in HAL/OS/library providers
                             |
   ACK EM | native ACK | native LLVM/other | app Wasm | VM
                             |
   physical boards | emulators | desktop | browser | simulation
```

A stable source API and a versioned semantic contract are shared; compiled library objects are specific to their CPU, machine model, object format, ABI, runtime and provider. An EM22 object is not interchangeable with EM44 or native ARM ELF. An ARM ELF object produced by two compilers is not automatically link-compatible merely because the architecture and file format match. Separate independently linked programs can also use message or host-call adapters instead of direct binary linking.

### 3.1 C implementation profiles

| Profile | Implementation | Required facilities | Intended uses |
| --- | --- | --- | --- |
| `micro` | strict portable C89/C90 subset | explicit buffers and workspace, no implicit heap, no OS, optional soft math | 8051/STC, 6502, 8080/Z80, AVR, constrained EM |
| `portable` | C89-first; optional qualified C99 modules | allocator and files only when explicitly selected; optional float/wide arithmetic | retro systems with more memory, MCU, native/EM applications |
| `extended` | C99/C11 or later where justified | optional heap, OS services, threads, SIMD, 64-bit, crypto or database providers | desktops, larger MCUs, native Wasm/WASI as applicable |

C89-compatible public interfaces for all profiles. Headers may declare optional capability-gated types and functions but cannot require C99 just to include a baseline header. A C89 caller can use a C99 provider only through an independently demonstrated compatible object/ABI/runtime boundary. If the boundary cannot be demonstrated, compile everything through one qualified compiler, provide a small compatible implementation, or use an explicit host/process interface; never cast or coerce incompatible pointers/objects. No attempt to translate arbitrary C99/C11 source to C89 automatically.

Keep the compiler's implementation language separate from the emitted application's C dialect. A C11-hosted compiler can emit C89 applications. CrispBASIC and CrispLogo rich C99 output remains independent of compact ACK output. Cowgol retains native and Cgen paths. Do not regress an existing language's semantics to make a smaller library profile appear supported; reject unsupported features clearly or expose a distinct opt-in profile.

### 3.2 Pascal language profiles

| Profile | Features | Approach |
| --- | --- | --- |
| `p0` classical | Verified ISO Pascal subset; procedural routines, fixed arrays/records, explicit bounds, no mandatory heap | Initial ACK target; native Pascal core usable with no modern RTL dependency |
| `p1` modular | Reusable procedural modules; typed imports/exports, visibility and deterministic initialization | Start with existing external procedure/function mechanisms and deterministic source composition as applicable, then real frontend module support |
| `p2` extended procedural | Selected Turbo Pascal-style units, strings, types, records and other justified extensions | Incremental compatibility and regression tests; not a claim of full Turbo Pascal |
| `p3` object | Optional classes, managed strings, dynamic arrays, exceptions, generics and other Object Pascal features | Long-term compiler-owned work; qualify each feature before admitting modern libraries |

Do not assume the names `unit`, `interface`, `implementation`, `uses`, namespaces or Delphi calling convention directives are already accepted by ACK. Logical module names in this plan are not syntax promises. First prove reusable P0 routines, external calls and source-mapped composition; use generated namespaced symbols and unambiguous collision handling. Modules must have explicit initialization dependencies and cycle diagnostics, no hidden startup cost; P0 may use explicit `init` calls. Later design separate compilation, interface fingerprints, compiler diagnostics and source/debug mapping in ACK's frontend. Rich features must be motivated by actual library workloads and must not become prerequisites for P0/P1.

### 3.3 Repository layout (proposed)

```text
crisplib/
  README.md  PLAN.md  LICENSE
  include/crisp/            # C89-compatible public headers
  c/core/                   # strict C89 implementations
  c/portable/               # optional portable C89/C99 implementations
  c/extended/               # richer C99/C11 provider implementations
  pascal/core/              # native P0/P1 algorithms
  pascal/extended/          # optional P2/P3 algorithms
  pascal/modules/           # module metadata / frontend-compatible sources
  hal/                      # versioned hardware contracts
  platforms/                # board, emulator, desktop and Wasm providers
  abi/                      # semantic API schema, target profile references
  bindings/{pascal,basic,logo,cowgol,modula2,ackbasic}/
  vendor/                   # admitted upstream source only, pinned
  licenses/                 # third-party SPDX, notices and provenance
  tools/                    # generator, build, size audit and package helpers
  tests/{vectors,unit,abi,interop,negative,platform,packaging}/
  examples/                 # original or explicitly admitted licensed examples
  docs/                     # API/dialect/target guides; generated catalogs
  reports/                  # source-bound qualification summaries and receipts
```

The names are provisional but use one repository and avoid a mandatory dependency on a second Pascal library project. No duplication of unrelated compiler internals or wholesale copies of entire toolchain trees.

## 4. ABI and type contract (CLIB01)

C standard versions are source-level concerns. Interoperation requires explicit semantics and an independently measured target ABI. Reference ACK SC01/EM01/W64 data models for ACK routes and use audited target facts for others. A profile identifies compiler, version, architecture/ISA, endian, alignment, word/int/long/pointer/size widths, exact-width integers, float representation, address spaces, calling convention, symbol naming, argument promotion, return and stack rules, object/image format, startup/runtime, OS/board, available services, and budgets. Keep platform facts machine-readable and generated from or checked against the actual toolchain.

Illustrative data models (verify each selected compiler profile):

| Profile | int | long | pointer |
| --- | ---: | ---: | ---: |
| ACK EM22 | 16 | 32 | 16 |
| ACK EM44 | 32 | 32 | 32 |
| Typical AVR | 16 | 32 | 16 |
| Typical ARM Cortex-M / Wasm32 | 32 | 32 | 32 |
| Linux/macOS LP64 x86-64/AArch64 | 32 | 64 | 64 |
| Windows LLP64 | 32 | 32 | 64 |

Bits, not bytes. Never infer float support or object compatibility from this table. The 8051 can have distinct code/data/xdata address spaces: specify pointer classes and memory-model constraints, not just width.

`include/crisp/types.h` currently provides `cl_u8`, `cl_u16`, `cl_size` and `cl_status`. The search header provides `cl_i16` from a signed short or int with range −32,768 through 32,767 and size two octets. Signed 8-bit types, signed and unsigned 32-bit types, optional 64-bit types, floating-point types and handles are planned as modules require them. Use `<stdint.h>` where available; generate C89 definitions from verified profiles using `<limits.h>`, or refuse if exact widths cannot be provided. Use C89 compile-time assertions and executed ABI probes. A 16-bit Pascal `integer` must not silently truncate a 32-bit C value; use checked conversion and distinct Pascal declarations/adapters. If an exact 64-bit semantic value is implemented by two words, do not expose that as a native 64-bit scalar ABI. No unconditional typedef for unsupported exact types. Verify `CHAR_BIT`, signedness and representation where needed.

Start with fixed-width scalar values, explicitly sized caller-provided buffers, out parameters and defined status codes. For tiny targets, omit heap ownership and handles unless a module needs them. Use opaque handles with defined invalid values and lifecycle for richer profiles. Specify buffer encoding (bytes vs UTF-8 vs dialect text), embedded NUL handling, maximum lengths, aliasing, overlap, alignment, null behavior, output validity after failure, arithmetic overflow and error mapping. No language-managed object, exception, raw exposed memory address in high-level code, variadic function, bitfield, struct return by value, implicit allocator or arbitrary callback in the initial ABI. An allocator, callback, async I/O or thread-safe profile requires a versioned extension and tests. No stack unwinding across foreign boundaries.

For shared structured data prefer flattened scalar arguments and serialized byte formats; when a C struct is unavoidable, version it and check size/offset/alignment on both sides. Do not use native struct dumps as portable file/wire formats. Explicit byte order in wire encodings. For buffer lengths use profile-specific `cl_size` with range checking; use explicit fixed-width lengths in serialized representations. Define symbol namespace `cl_`, ABI major/minor and feature IDs; include profile/runtime identity in archive and manifest names. Fail closed when versions, word/pointer widths, required features, startup or provider are incompatible.

Example proposed C89 header (exact typedef definitions and status values to be qualified, not a released API):

```c
#ifndef CRISP_CRC_H
#define CRISP_CRC_H
#include <crisp/types.h>
cl_status cl_crc16(const cl_u8 *data, cl_size length, cl_u16 *result);
#endif
```

CRC-16/CCITT-FALSE: polynomial 0x1021, initial value 0xFFFF, refin=false, refout=false, xorout=0; canonical check value for ASCII `123456789` is `0x29B1`. Define empty input, null handling and out-parameter semantics. Test streaming chunks, high bytes, boundaries, null/invalid inputs and output preservation. This is a checksum, not a cryptographic integrity/authentication primitive.

## 5. Mixed-language linking and execution routes

### ACK EM first

Use the existing external-EM contract ([ACK external EM guide](https://github.com/CrispStrobe/ack/blob/main/doc/EXTERNAL-EM.md)), not a new bytecode format. Begin with full EM44 and independently qualify EM22 afterward. EM24 and wider models only after their own ABI gates. Generate C library `.e`/objects with ACK; link consumer modules with the corresponding runtime/startup, symbol names, EM model and provider. Archive extraction and initialization semantics require proof. Use explicit C-call wrappers for ACK Pascal and Cowgol, with argument/return, stack, register/workspace and pointer checks; establish both language-main directions as needed. Existing C startup success does not prove a Pascal startup/runtime combination. Verify Pascal file/runtime initialization, entry point, exit semantics, traps, ownership and coexistence of runtime helpers; avoid duplicate startup or symbol collisions. An externally linkable `.e` alone is not proof of correct interoperation.

Run the same known-answer fixture using native Pascal-only and C-backed Pascal paths, then C, compact CrispBASIC, compact CrispLogo, Cowgol, Modula-2 and eventually ACK BASIC. Exercise actual linked images via full native EM runner, Wasm-hosted EM runner, native Linux i386 and appropriate retro outputs; verify instructions/steps, return statuses and source locations on failures. Reject mismatched profiles and malformed imports before publishing output. Keep compact integer-only EMVM distinct from full EM interpreter. Do not infer native board suitability from a hosted EM run.

### Native and application Wasm routes

| Target family | Candidate route (not a qualification claim) |
| --- | --- |
| CP/M 8080/Z80 | ACK C89 + model-specific archive; 8080/Z80 compatibility proven separately |
| DOS 8086/186/286 and later DOS | ACK C89 + actual executable/startup and memory-model tests |
| 6502 (Eater/retro variants) | qualified ACK C89 backend or compatible platform provider; select small modules |
| 8051/STC | ACK C89 compact providers, code/data/xdata and ISR constraints; each part's capacity separately |
| Uno/Nano AVR | qualified AVR provider; C89/C99 according to route, audited linker/CRT |
| RP2040/RP2350, micro:bit v2, STM32 | qualified ARM or applicable RISC-V toolchain/SDK, board startup and flash format; distinct RP2350 ISA choices |
| ESP8266, ESP32/C3/S3 | actual Xtensa/RISC-V target provider; vendor/toolchain and runtime license audit per route |
| Linux i386 | qualified ACK native pilot; independent modern toolchain route where useful |
| Linux x86-64/AArch64 | Clang/LLVM-compatible native C99 providers; future ACK native64 separately qualified |
| macOS x86-64/AArch64, Windows x64/ARM64 | native host ABI, loader/CRT and toolchain qualified for each; no inference from Linux |
| Wasm32 standalone | Clang/LLD with pinned freestanding or WASI sysroot, explicit imports; browser and WASI hosts separate |
| Wasm-hosted EM | ACK C89 to EM, then pinned full EM runner, explicit host service/capability imports |
| Brickwright | simulated board/VM provider or actual simulated CPU firmware; distinguish simulation API behavior from hardware execution |

Consider FreeBSD, Linux RV64 and other maintained ACK targets once a named workload and supplier evidence justify a row. Do not assume a native backend, emulator, LLVM toolchain or board SDK exists or is entirely permissive for every row. Toolchain route, object format, actual execution and distributable closure are separate facts. GCC/SDCC/FPC and other nonpermissive tools may be optional external development/reference routes under the policy in section 10; they are not bundled production dependencies.

## 6. Libraries and module roadmap

### 6.1 Native Pascal core and C89 core

Prioritize these logical modules; expose equivalent stable operations where both native Pascal and C implementations make sense. The Pascal-native core must be usable without CrispLib C or FPC/Delphi RTL code.

| Module | Scope | Initial tier |
| --- | --- | --- |
| Types | exact types or explicitly limited variants, conversions, limits, statuses | P0 / micro |
| Arrays | bounded copy/fill, min/max, sorting (insertion and later efficient sort), search | P0 / micro |
| Strings | bounded byte/character buffers, compare, trim, parse, format, encoding policy | P0 / micro |
| Checksum | CRC16, CRC32, Adler32, selected simple checksums | P0 / micro |
| Random | reproducible PRNG with defined seed and reference vectors; not crypto | P0 / micro |
| Math / Fixed | checked integer math, rounding, saturation, fixed-point; optional float math | P0 / micro |
| Encoding | hexadecimal, Base64, other selected encodings | P0/P1 / micro/portable |
| Collections | bounded stack, queue/ring buffer, list, map/tree as capacity permits | P0/P1 / micro/portable |
| DateTime | pure calendar calculations, explicit epoch/timezone policy; platform clocks via HAL | P0/P1 / portable |
| IO | console, byte streams, files through platform adapters | P1 / portable |
| JSON | minimal caller-buffer tokenization/streaming, later full DOM | P1 / portable |
| Graphics | pixels, lines, rectangles, clipping, bitmap primitives; later richer graphics | P0/P1 / micro/portable |
| Board | GPIO, time, UART, SPI, I2C, PWM, ADC, sensors and displays | P1 / micro/portable |

Separate integer and floating-point modules; don't link decimal conversion, filesystem or heap merely to use checksum or GPIO. Define deterministic no-heap variants and explicit initialization where appropriate. Provide pure algorithms and separate stateful provider code. Small P0 math functions may use constrained integer variants rather than pretending binary64 support on every target.

### 6.2 Candidate permissive Pascal libraries

This is a research queue, **not an approved vendor inventory**. The license labels and source-size observations in the preliminary survey are leads to reverify at pinned revisions; source KiB/MiB figures are not binary/RAM estimates. Audit individual files, dependency and asset notices before admission. Do not import GPL/LGPL/MPL code, including linking-exception variants, into production. Avoid exposing cryptographic implementations before appropriate correctness, side-channel and maintenance review.

| Candidate / upstream | Functionality | Intended treatment |
| --- | --- | --- |
| [UnoLib](https://github.com/ackarwow/unolib) (~214 KiB lib; MIT candidate) | AVR GPIO, ADC, UART, I2C, SPI, timers, fixed/floating maths, LCD, RTC, sensors | First embedded API and procedural-code review; FPC/AVR constructs need adaptation |
| [PicoMath](https://picomath.org/) (public-domain candidate) | small numerical routines | First portable procedural math review; verify per-routine provenance |
| [AMath/DAMath and utilities](https://www.wolfgang-ehrhardt.de/misc_en.html), [CRC/hash](https://www.wolfgang-ehrhardt.de/crchash_de.html) (per-package permissive candidates) | trig, special functions, dates, bit arrays, random, checksums, hashes, multiprecision | Isolate procedural routines; verify exact license and 16-bit/float requirements |
| [G-Pascal](https://github.com/nickgammon/G-Pascal) | 6502 Pascal implementation and hardware examples | Architecture/reference and individually admitted code, not a drop-in library |
| [Mad Pascal](https://github.com/tebe6502/Mad-Pascal) (~1.24 MiB library survey) | retro targets, graphics, compression | Research only; mixed/uncertain per-file licenses must not enter production |
| [SimpleBaseLib4Pascal](https://github.com/Xor-el/SimpleBaseLib4Pascal) (~234 KiB) | base encodings | Selected algorithm review; modern runtime compatibility gate |
| [LGenerics](https://github.com/avk959/LGenerics) (~5.22 MiB) | collections, search/sort, graphs, JSON, CSV, compression | Extended P2/P3 candidates, not initial P0 dependency |
| [PascalUtils](https://github.com/isemenkov/pascalutils) (~187 KiB) | containers/data structures | License and dialect audit; selected ports |
| [Tiny.Library](https://github.com/d-mozulyov/Tiny.Library) (~3 MiB core) | strings, buffers, generics, RTTI, marshalling | Extended only; audit bundled third-party C/assembly and sources |
| [mathlib-fp](https://github.com/ikelaiah/mathlib-fp) (~1.94 MiB) | linear algebra, statistics, numerical analysis, DSP/ML | Extended maths; modular dependency review |
| [pas-core-math](https://github.com/joaopauloschuler/pas-core-math) (~1.88 MiB) | correctly rounded math | Modern float/architecture profile review; not a small universal core |
| [TRegExpr](https://github.com/andgineer/TRegExpr) (~4.19 MiB incl. ~4 MiB Unicode tables) | regex and Unicode | Extended; consider bounded smaller dialect separately |
| [JsonDataObjects](https://github.com/ahausladen/JsonDataObjects) (~314 KiB), [SAX for Pascal](https://sourceforge.net/projects/saxforpascal/) | JSON/XML | Extended structured data, verify license and parser limits |
| [Zstandard Pascal](https://github.com/Xelitan/Free-Pascal-port-of-ZStandard-compressor-decompressor) (~1.17 MiB) | compression | Extended; size, license, robustness and platform review |
| [HashLib4Pascal](https://github.com/Xor-el/HashLib4Pascal) (~3.57 MiB), [CryptoLib4Pascal](https://github.com/Xor-el/CryptoLib4Pascal) (~16 MiB) | hashes, MACs, crypto, bignums | Extended only, security and dependency review |
| [Ararat Synapse](https://github.com/geby/synapse) (~1.94 MiB), [Indy](https://github.com/IndySockets/Indy) (~9.35 MiB), [Horse](https://github.com/HashLoad/horse) (~1.10 MiB) | sockets, protocols, serial, HTTP | Host-only providers initially; check actual license options and underlying providers |
| [Image32](https://github.com/AngusJohnson/Image32) (~1.62 MiB), [PXL](https://asphyre.net/products/pxl), [PasVulkan](https://github.com/BeRo1985/pasvulkan) | graphics, SVG, peripheral/3D support | Selective rendering algorithms or extended providers; exclude nonpermissive assets |
| [SDL2 for Pascal](https://github.com/PascalGameDevelopment/SDL2-for-Pascal), [raylib-pascal](https://github.com/drezgames/raylib-pascal), [SQLite3-Delphi-FPC](https://github.com/plashenkov/SQLite3-Delphi-FPC) | native library bindings | Compare with generated CrispLib C bindings rather than blindly duplicate them |

Explicit exclusions under the current policy include modified-LGPL FPC RTL, GPL/LGPL JsonTools, mORMot's copyleft license options, LGPL Castle Game Engine, MPL/LGPL Graphics32 and other copyleft packages. FPC/Delphi-specific language features and RTL dependencies are not permissible imports merely because the library source has a permissive top-level license. External FPC can serve as an optional oracle; do not ship its RTL in CrispLib artifacts.

### 6.3 Candidate C providers

Prioritize small C89-friendly libraries, but verify upstream source dialect, configuration macros, type assumptions, libc and licensing at the chosen revision. No automatic wholesale vendoring. Select a minimal feature slice and maintain patch provenance; license alternatives must permit the specific selected files and linked closure.

| Candidate | Permissive license lead | Scope and first route |
| --- | --- | --- |
| [jsmn](https://github.com/zserge/jsmn) | MIT | no-allocation minimal JSON tokenizer; first C89/EM proof |
| [inih](https://github.com/benhoyt/inih) | BSD-3-Clause | bounded INI parser; test stack/line-buffer config and libc |
| [cJSON](https://github.com/DaveGamble/cJSON) | MIT | rich JSON DOM; separate heap/binary64 requirements from tokenization |
| [libfixmath](https://github.com/PetteriAimonen/libfixmath) | MIT | fixed point, audit wide types/arithmetic and portable fallback |
| [HAGL](https://github.com/tuupola/hagl) | MIT | embedded graphics; route through versioned drawing HAL |
| [miniz](https://github.com/richgel999/miniz) | MIT candidate | selected DEFLATE/ZIP, audit exact source dialect, file/heap needs |
| [LZ4](https://github.com/lz4/lz4) | BSD-2-Clause library | compression; investigate `long long`/wide operations and small-buffer profile; exclude nonpermissive CLI files |
| [littlefs](https://github.com/littlefs-project/littlefs) | BSD-3-Clause | flash FS on block HAL; modern C compatibility and power-loss tests |
| [Monocypher](https://github.com/LoupVaillant/Monocypher) | BSD-2-Clause / CC0 options | modern C crypto; audited implementation, constant-time/entropy/error contracts |
| [SQLite](https://sqlite.org/) | public domain candidate | large host-oriented database provider; optional OS/storage/allocator features |
| [SDL](https://github.com/libsdl-org/SDL), [raylib](https://github.com/raysan5/raylib) | zlib candidates | optional desktop/graphics providers; separate dependencies and assets audit |

For a library requiring modern C, first prefer a modern independently qualified provider on capable targets. Port a small necessary subset to strict C89 only when that makes sense. A reviewed portability shim can supply standard types, macros and simple libc services, but cannot create missing exact64, address-space, alignment or floating-point semantics. Avoid insecure home-grown substitutes for serious cryptographic functions.

## 7. Bindings, API metadata and IDE integration

Define a versioned declarative schema with module/function IDs, semantic types, parameter direction, encoding, nullability, ownership/lifetime, status codes, supported profile/capability IDs, calling convention adapter, allocation/workspace rules, side effects, resource bounds, since/deprecated versions and documentation. Semantic types such as `bytes` lower to pointer + profile-sized length; generated ABI signatures carry the actual status/out parameters. Generate declarations only where representable and stable; generated code is deterministic and checked against independent ABI probes. Support provider substitution behind stable API IDs.

Example intent (not the finalized schema):

```json
{
  "schema_version": 1,
  "module": "checksum",
  "function": "crc16",
  "abi_symbol": "cl_crc16",
  "parameters": [{"name":"data", "type":"bytes", "direction":"in", "ownership":"borrowed"}],
  "result": "u16",
  "abi_result": "status+out",
  "allocation": "none",
  "profile": "micro"
}
```

Generate public C headers, Pascal declarations/adapters, Cowgol interfaces, Modula-2 and ACK BASIC adapters, CrispBASIC and Logo builtin metadata/wrappers, test scaffolding and documentation. Runtime wrappers still require implementation where language semantics differ. Bindings should use idiomatic APIs and compiler/interpreter parity, not raw pointers in BASIC/Logo. Use length checks, typed result conversion and a clear language-specific error mapping. For BASIC byte buffers, distinguish byte string from text and preserve NUL; for Logo, respect word/list representation and range; Cowgol's workspace-based internal convention needs explicit external ABI wrappers. For Pascal, first prove pointer/address and out-parameter conventions. Do not promise proposed syntax such as `FNcrc16` or `crc16` until language-owned gates pass.

Brickwright should consume a generated capability catalog for library selection, offline installation, build include/link options, API autocomplete, signatures/help, examples, target-aware diagnostics and source navigation. Use actual compiler/source maps for library debugging and stepping into/out of native routines; reuse existing shared source/debug contracts instead of inventing a parallel debugger. Show only modules available for the selected language/target/provider and distinguish planned, compile-only, executed, physical and distributable states. Never silently choose an incompatible provider or fetch a dependency at runtime without consent.

## 8. HAL, providers and simulation

Coordinate with ACK SC02 and existing CrispBASIC/CrispLogo/Cowgol board adapters. Define common semantic contracts for GPIO mode/read/write, PWM/duty/frequency, ADC/DAC, monotonic ticks/delay, UART buffering/read/write, SPI transactions, I2C transactions, graphics (pixel/line/rectangle), storage (block/stream), tones/audio, RNG/entropy and sensors. Not every board implements every operation. Use explicit capability bits, error results, time units/wraparound, ownership/initialization/deinit and electrical/board pin mapping. Device/host-specific blocking behavior, timeout, ISR/reentrancy and threading must be documented. Cryptographic entropy must not fall back silently to the educational PRNG.

A hardware provider supplies actual register/SDK operations; a Brickwright provider supplies deterministic simulated operations; desktop and Wasm hosts may supply virtual devices through explicit imports. Reuse an existing platform provider when it satisfies the contract rather than fork the driver. Compile target-native algorithms and optionally run real firmware under the corresponding emulator. Separate device simulation from host API simulation, and do not claim physical pin correctness from either alone.

First GPIO/time/UART fixture: initialize an allowed pin, drive a deterministic sequence, observe pin states and monotonic simulated timestamps, check unavailable-pin and unsupported-feature errors. Then qualify a real board/appropriate CPU emulator independently. Add SPI/I2C/display/sensor tests as capability-specific modules, with no silent stub returning success.

## 9. Resource budgets and qualification matrix

All estimates are targets, not measurements. Report incremental text/rodata, initialized data, BSS, worst observed stack/heap and required reservation, plus whole linked image, startup, ABI and provider costs. For Harvard/segmented systems report code and each RAM/address-space separately; do not treat disk size or compressed package size as flash size. Use tiny/no-heap profiles where possible; enforce fixed workspace, bounded input sizes, bounded recursion or iterative routines, explicit overflow/refusal. Test both successful paths and maximum/failing paths; include ISR/stack reservation where relevant. On targets where linker dead-code elimination is absent, use small separate archive members and verify extraction via maps and actual image differences.

Illustrative incremental code goals (not measured):

| Feature | Target budget |
| --- | ---: |
| GPIO / timers | 100–500 B each |
| CRC / simple checksums | 100 B–2 KiB |
| PRNG | 100 B–1 KiB |
| sorting/searching | 0.3–2 KiB |
| UART / SPI / I2C | 0.5–3 KiB each |
| fixed-point / bounded strings | 1–4 KiB each |
| basic 2D drawing | 1–8 KiB |
| streaming JSON/tokenizer | 2–10 KiB |
| minimal regex | 2–12 KiB |
| optional floating math | 4–32 KiB |

Start with a baseline empty app and one module at a time; compare whole image and link map. Test combinations, unused module absence, heap-free guarantees and boundary stack controls. Reuse the tiny target capacity methodology in [ACK I51 plan](https://github.com/CrispStrobe/ack/blob/main/doc/I51-PLAN.md) and CrispLogo's compact stack qualification. Existing 8051 constraints make a 1 KiB default buffer unacceptable for some parts; choose per-profile reservations rather than one arbitrary global size. Archive member granularity and startup/helper dependencies must be measured, including negative control with unused heavy math/file dependencies.

Qualification layers:

1. Source/dialect: strict C89 (`-std=c89 -pedantic-errors` where supported) and actual ACK compiler; modern C99/C11 builds separately; Pascal P0 syntax and real frontend; no language fallback masquerading as success.
2. Unit/semantic: independent known-answer tests, bounds and error tests, deterministic seeds, binary data and overflow; compare native Pascal and C implementations against the same vectors. Sanitizers/fuzzing on host for parsers and buffer handling; do not substitute for target execution.
3. ABI: independent sizeof/offset/calling probes, parameter/return widths, mixed-language calls, invalid profile/ownership/lifetime controls, startup/exit/runtime selection, address spaces, canaries and stack/workspace bounds.
4. Execution: actual native runner, EM runner, emulator, application Wasm, browser and/or physical board as named. Hosted execution and physical qualification remain separate. For Wasm test fresh/repeated instance, traps, bounded memory, imports and offline execution under applicable Node/WASI/browser workers; avoid filesystem/network assumptions.
5. Capacity: per-profile measured code/data/RAM/stack/heap and unused library/linker behavior; documented refusal when insufficient. Include negative deliberately over-budget case.
6. Distribution: build/install/extract/relocate offline, verify hash and notice inventory, reproduce sample with delivered SDK, detect missing/wrong model/provider/ABI and reject stale/altered manifest. Record exact source, dependencies, toolchain, flags, generated artifacts and independent expected results.

Catalog rows are per `(library version, module, language/dialect, compiler route, target/ABI/model, runtime, provider, feature profile)`. Record supported/unsupported/planned separately from tested stages, evidence links and limitations. A passing row never implies all CPUs, all boards, all languages or all features. Maintain CI tiers for quick core, ACK/EM, native, small-board, browser, extended/provider, license and packaging tests. Preserve known failures and explicit exclusions; do not silently skip a target to make CI green.

## 10. License, provenance and supply chain

Original CrispLib C/Pascal code is intended to be MIT. Add an appropriate MIT LICENSE and copyright attribution for original contributions before the first source release. All imported material retains its applicable license/notices; do not relicense third-party code as MIT. Admit only MIT, BSD, Apache-2.0, zlib, Boost, ISC, CC0/public-domain or similarly genuinely permissive terms after review. Consider patent/notice requirements and jurisdictional ambiguity for public-domain code. No NC, GPL, LGPL, MPL or other copyleft in the production/distribution path, including runtime/linking exceptions, examples, fonts, firmware, help text, generated code and transitive linked dependencies. A genuine choice of a permissive license in a dual-licensed project is acceptable only after per-file and dependency verification.

Separate production runtime/source/artifacts, external development/build tools, optional reference/oracle tools and excluded material. An externally installed GPL compiler can be an optional build/reference tool; its presence does not automatically make compiled output GPL, but inspect compiler-injected runtime, startup, compiler-rt/libc, SDK, generated files and any linked code. Never treat a linking exception as satisfying this project's strict permissive-only admission policy. Prefer ACK and audited Clang/LLVM/LLD and permissive runtime providers where feasible. Proprietary compilers/SDKs, unknown licenses and mandatory network services are not baseline requirements.

For each candidate record upstream URL, exact commit/tag, original license text and SPDX expressions per relevant file, copyright/attribution, admitted file inventory, hashes, patch history, dependency closure, rejected files and reason, source/binary proof and responsible review. Check generated tables, Unicode data, assets and embedded strings separately. Maintain SBOM/NOTICE and deterministic release inventory. License scanner is a supporting check, not legal clearance. Clean-room independently written implementations are preferable when provenance is uncertain; do not copy code or expressive documentation from excluded sources. No opaque prebuilt upstream artifacts in default packages.

## Pascal variant SDK for Brickwright

The first two EM44 source packages are implemented in review. CrispLib owns library source, declarations, package identity and replay evidence.
Brickwright owns editing, running, project persistence, source stepping and exports. ACK owns its compiler, linker, runtimes and target packages.
Coordinate changes with the [Brickwright consumer plan](https://github.com/CrispStrobe/brickwright/blob/main/PLAN.md#pascal-variants-in-the-code-tab) and [ACK producer plan](https://github.com/CrispStrobe/ack/blob/main/PLAN.md#ack-pascal-deliverables-for-brickwright).

**Handoff on 5 December 2026.** The supplier base `505ecb6803dff500fe5f908851c3946592f7439c` has CRC, search, sort, PRNG and hex. Its saved catalog has five modules across nine consumers. [#13](https://github.com/CrispStrobe/CrispLib/pull/13) incorporates the generated declaration from this base. Its standalone EM44 SDK and the updated [Brickwright #2318](https://github.com/CrispStrobe/brickwright/pull/2318) lesson share the same 2,912-byte source.
[#14](https://github.com/CrispStrobe/CrispLib/pull/14) adds the C89 EM44 SDK. It includes generated Pascal declarations, C implementation, adapter, headers, source map and the exact compiler request. It reproduces the canonical and edited results, upstream vectors and guard tests with native ACK, the Wasm EM runner and the candidate public compiler. Compile the package with `python3 tools/build-pascal-crc.py --provider c89 crc16-em44-c89.zip` on #14.
The [Brickwright C89 consumer in #2322](https://github.com/CrispStrobe/brickwright/pull/2322) reopens and runs the edited SB3 in Chromium against the provider-capable candidate. To complete CLIB-PAS-05 for the deployed app, consume a published ACK package advertising `targetDetails.em44.pascalCProviderVersion === 1` from [ACK #172](https://github.com/CrispStrobe/ack/pull/172), and replay the linked provider in the installed editor after the Brickwright pin update. The currently released standalone package has a [separate cold offline receipt](https://github.com/CrispStrobe/ack/pull/173). EM22 packaging, the additional dialects, and the wider validator remain open.
The pending [jsmn](https://github.com/CrispStrobe/CrispLib/pull/6) and [INI](https://github.com/CrispStrobe/CrispLib/pull/7) tracks have their own C-provider and downstream requirements.
Before each task, fetch current refs and consult the open/merged supplier and linked consumer PRs. Record the three exact checkout SHAs, modules present and pending branches in the PR.
Use the current reviewed sources for each fixture. A branch title or a pending PR supplies no package or deployment guarantee.

### CLIB-PAS-01 — Describe Pascal routes without changing existing consumer coverage

**Dependencies and inputs.** Builds on CLIB01/03/06/16. Read §3.2, `abi/modules/crc16.json`, `tools/check-catalog.py`, `tools/catalog_evidence.py`, `docs/ack-crc16.md` and the ACK and Brickwright plan sections linked above.

1. Add a versioned route manifest and validator under `abi/` and `tools/`. Put the manifest outside `abi/modules/*.json`, which the existing validator treats as module descriptors.
   Reuse the shared variant/engine identifiers agreed with Brickwright and its toolchain manifests. Keep CrispLib's `p0`–`p3` as library language profiles.
2. For each row record module/API version, required language features, engine and dialect, provider (standalone Pascal or C through a named ABI), target/model, output format, runner/host, source and artifact identities, and supported operations.
   Use the catalog's existing module IDs. Distinguish a host compiler, the generated guest artifact and its execution engine. Qualify the same EM22 image on native and Wasm-hosted EM runners independently.
3. Add one qualified supplier row for each reproduced CRC provider/route and a separately identified downstream receipt for each later installed Brickwright run.
   Keep planned, refused and out-of-capacity rows out of selectable capabilities. A new engine's acceptance of one P0 module grants only that row.
4. Test schema-version refusal, duplicate/missing IDs, an unrecognized ABI, a stale hash and a provider inferred only from its name. Keep deterministic sort order and output.

**Done when** the existing exact nine-consumer validation passes for the selected base and the route validator accepts positive fixtures and rejects every negative fixture.
The same descriptor can express a standalone-only backend and an ACK mixed link. No JS/Python worker receipt can satisfy a Pascal editor execution.
Introduce a tenth mandatory consumer only via a separately versioned migration with evidence for every applicable module.

### CLIB-PAS-02 — Supply a relocatable CRC example for both ACK providers

**Dependencies and inputs.** Uses CLIB-PAS-01 and CLIB03/04/10. Start with `tests/ack/check.p`, `pascal/core/crc16-type.p.inc`, `pascal/core/crc16.p.inc`, `bindings/ack/crc16-external.p.inc`, `bindings/ack/crc_adapter.c` and `c/core/crc16.c`.

1. Package one editable Pascal caller and its two explicit provider configurations. The standalone configuration composes the declarations and P0 implementation. The mixed configuration selects ACK's Pascal startup, foreign declarations, adapter and compiled C89 provider for the selected model.
   Preserve original paths and line locations when expanding includes. Emit source maps for compiler errors and stepping, including a deliberate error inside an included file.
2. Run the upstream fixture for both configurations on EM22 and EM44, then exercise the Wasm-hosted EM runners from `.github/workflows/ack.yml`.
   Replay `123456789` → `29B1`, empty → `FFFF`, bytes `00 80 FF` → `C9F4`, checked lengths, invalid octet, preserved state and guard words. Compare exact stdout and exit status.
3. Omit the foreign provider, mix the EM44 object into EM22, exceed the fixed 16-byte buffer, and damage a package member.
   Check the expected phase and diagnostic for each failure. Run the standalone program with the foreign adapter and C implementation absent.

**Done when** a clean relocated SDK compiles and runs the fixture, each error points to its originating file/line or package member, and a downstream consumer can reproduce it from the manifest alone.
On a checkout with the pinned ACK SDK installed, set ACKDIR to the SDK root (the parent of bin/ack). Set CRISP_EM_PACKAGE to the pinned Brickwright static/ack-wasm-cpm directory containing em.mjs, as in the workflow. From CrispLib run

```sh
python3 tools/test-ack.py --ack "$ACKDIR" --target em22 --target em44
python3 tools/test-ack.py --ack "$ACKDIR" --target em22-wasm --target em44-wasm --em-package "$CRISP_EM_PACKAGE"
```

### CLIB-PAS-03 — Qualify the shared source on one additional engine at a time

**Dependencies and inputs.** Uses CLIB-PAS-01/02 and CLIB11/15. Take the exact candidate revision and admitted file list from the Brickwright variant intake.
Start with P5's classical P-code path, then Pascual's Pascal-to-C path. Give P6/Pascaline and each retro guest a separate row when scheduled. ACK fixtures containing `#include` or `extern` need explicit handling on other engines.

1. Build a Pascal-only standalone source from the original includes, preserving type identity, array lower bounds and locations. If a candidate lacks a feature, record the first minimal failing fixture, diagnostic and affected modules.
   Test arrays with explicit bounds, packed layout where observable, nested procedures, `var` mutation and alias-sensitive guards, signed integer range, character width and file/console assumptions. Enable a module only for the feature set actually used and tested.
2. Execute CRC against the same vectors on each admitted engine's own runtime. Add the signed search, sort, PRNG and hex vectors where supplied by the chosen CrispLib revision. Include empty, negative, duplicate, over-capacity and composed-module cases applicable to each.
   For a C-backed-only module such as jsmn, test the actual foreign link with correct widths/layout/return convention, or publish an explicit unavailable outcome for that provider.
3. For Pascual, capture the generated C dialect, runtime files, host C toolchain and executable/guest target. Confirm the emitted program compiles and runs with the claimed toolchain.
   Target C89/C99 distinctions matter for a named ACK or Clang route. A successful desktop run covers that desktop route alone.
4. Record upstream license and notices per shipped compiler source, runtime, generated/linked component, tests and guest assets. Fingerprint build inputs and pin bootstrap tools separately. Admit only reviewed permissive production closures.

**Done when** each engine's receipt names the compiler/dialect, provider, model, runner, actual result and supported feature subset, or records a reproducible blocker. A refused feature stays unavailable in the consumer.

### CLIB-PAS-04 — Package sizes, provenance and offline installation

**Dependencies and inputs.** Uses CLIB-PAS-01/02 plus successful CLIB-PAS-03 rows as available. Extends CLIB08/13/15/16/17. Reuse the existing release manifest or add the smallest versioned Pascal package extension.

1. Group source, generated declarations, target-specific objects or archives, source maps, API metadata, runnable examples, licenses and hashes by variant/provider/model.
   Generate identical member hashes twice from the same pinned inputs. Relocate the package and run with network access disabled.
2. Report raw and compressed download bytes separately from compiler, interpreter/worker, per-program image, data/BSS, heap and stack. Use empty, available-but-unused, and one-call programs with identical flags and runtime.
   Record actual reservation and measured peaks separately, including the measurement method. Mark unmeasured fields. For a constrained target, measure an at-limit case and refuse one over target capacity before export.
3. Reject mismatched compiler/ABI/schema, missing or corrupted members, unsupported modules, and requests for C providers on standalone-only routes. Show that opt-out loads no variant pack or library bytes into a new project.

**Done when** a machine-readable manifest, notice inventory, size table, reproducible commands and offline relocated replay are published together for each qualified route.
Write a dated report under `reports/`. Attach the exact artifact digest and installation command needed by Brickwright. Pass the consumer the tools and parameters that produced those bytes.

### CLIB-PAS-05 — Verify the installed Brickwright consumer and preserve existing integrations

**Dependencies and inputs.** Uses CLIB-PAS-02/04 and the first functioning Brickwright Pascal Code-tab adapter. Reuse `docs/brickwright.md`, `tools/test-brickwright.mjs`, the four existing CI lanes and the matching installed Brickwright revision.

1. Add a separate supplier/downstream replay that feeds the editable Pascal source through the installed production build and worker. Select the advertised variant, provider and target, run offline twice in fresh sessions, verify canonical output and an actionable error, and verify that an edited input changes the result. Exercise cancellation and a clean subsequent run.
2. Preserve the current catalog and its independent host C, ACK Pascal, Modula-2, ACK BASIC, Cowgol, CrispBASIC, CrispLogo, Brickwright JavaScript and Brickwright Python replays.
   Source, fixtures, providers and pinned runtime inputs must match each recorded result. Regenerate current receipts using the workflows on the chosen base. Use a saved record only to validate that historical checkout.
3. Record full producer and downstream commits, actual command, expected and actual transcript, hashes, artifact format and measured sizes. Pass the installed result to Brickwright's interactive UI acceptance job for persistence, export and debugging. Report exactly which layer ran each check.

**Done when** both supplier and installed downstream CI pass the new Pascal route and all existing consumer jobs, including missing-provider and stale-evidence controls.
Publish the compatible pin pair and cross-link both PRs and the dated report. The user-facing selector may enable precisely the rows the installed package passed.
For the five-module base use `reports/2026-12-05/hex-five-modules.jsonl`. For the original CRC snapshot the catalog replay is `python3 tools/check-catalog.py --require-all --evidence reports/2026-12-05/crc16.jsonl`.
For the six-module snapshot, use `reports/2026-12-05/json-six-modules.jsonl` with the same command and run `python3 tools/generate-ack-bindings.py --check` on that checkout.

## 11. ACK C99 and Pascal frontend evolution

This is a parallel compiler-owned lane, not a blocker for CrispLib micro. Coordinate with W64 and existing ACK plans. Prioritize a verified portability header (`stdint.h`, `stdbool.h` or equivalents), C99 lexical comments, mixed declarations, `for` declarations, `inline` semantics, designated initializers, compound literals, variadic macros and flexible array members based on real library needs. Treat exact signed/unsigned `long long` semantics, conversions, constants, codegen, helpers and ABI as W64-related backend work, not a typedef or syntactic patch. Test floating-point and runtime functionality separately. Defer VLAs/complex arithmetic/atomics unless justified; VLAs particularly conflict with bounded small stacks. A restricted normalization pass can desugar safe syntax with source maps and explicit refusals, never silently change overflow, lifetimes, initialization, alignment or evaluation semantics. Retain strict C89 as a qualified profile and regression gate.

For Pascal, inventory current ACK capabilities before module syntax, exact types and foreign ABI extensions. Prefer small source-compatible P0/P1 improvements, deterministic module assembly with source maps, then genuine separately compiled units/uses, export/import interfaces and initialization. Qualify new language features with corpus and real module workloads. P2/P3 are incremental, optional and do not require importing any copyleft RTL. Keep dialect flags and compiler diagnostics precise.

## 12. Scoped work items and definitions of done

Track each consumer route against a named frontend revision, provider, test program and expected output. A source declaration, patch or generated declaration alone does not qualify a route. Each PR should have a bounded scope, tests, recorded negative controls, resource impact, license admission and a source-bound receipt. Save incremental checkpoints remotely, reconcile current branches and avoid marking a design document as implementation evidence.

| ID | Owner / dependencies | Scope and definition of done |
| --- | --- | --- |
| CLIB01 | CrispLib + ACK SC01/EM01 | **Type/ABI v1.** Machine-readable EM22/EM44 + native host profiles; strict C89 header and actual ACK/native probes for widths, status, buffer lengths, argument/return, stack and incompatible-model refusal. Publish versioned contract and capability schema. |
| CLIB02 | CrispLib C; CLIB01 | **Micro core.** CRC16, bounded sort/search, PRNG, encoding and fixed math in individually linkable C89 modules. Real ACK and strict Clang C89 tests; independent vectors, zero hidden heap, measured link maps and unused-module controls. |
| CLIB03 | CrispLib Pascal + ACK frontend; CLIB01 | **Native P0 core.** Matching Pascal checksum/sort/search/PRNG/fixed routines, no C or modern RTL dependency for standalone use; real ACK Pascal execution, reference vectors, bounds/errors and measured capacities. |
| CLIB04 | ACK EM06 + CrispLib; CLIB01–03 | **Mixed Pascal/C.** Pascal caller invokes real compiled C CRC, buffer and scalar routines on full EM44 and separate EM22; prove language startup/runtime and reverse-call subset where needed, returns/out params, data sizes, stack canaries, malformed/mismatched link refusal. Native i386 and one small native target replay. |
| CLIB05 | Language repo owners; CLIB04, CLIB06 | **Multi-language adapters.** Cowgol, CrispBASIC compact/rich, CrispLogo compact/rich and optionally interpreter routes, Modula-2 and ACK BASIC. Actual linked execution or explicit qualified host-call provider; semantic parity and error mapping; no raw unsafe address API. Separate receipts per dialect/route. |
| CLIB06 | CrispLib; CLIB01 | **Binding generator.** Versioned semantic schema, reproducible C/Pascal/Cowgol/other declarations, wrappers and docs; golden and independent ABI checks; invalid schemas/unsupported types rejected; no generated stub masquerading as implemented service. |
| CLIB07 | CrispLib + SC02/HAL owners; CLIB01/06 | **HAL pilot.** GPIO/time/UART contracts and at least one real or emulated hardware route plus deterministic simulation provider; explicit unsupported errors, timing and pin/ISR constraints; then SPI/I2C/PWM/ADC/drawing slices. |
| CLIB08 | CrispLib + platform/compiler owners; CLIB02–07 as relevant | **Small targets.** Start CP/M-80 and DOS86, add 6502, AVR and STC separately. Qualify executed vectors, memory models, map/stack/heap/ISR budgets, minimal-link controls, over-capacity refusal and independent tool/runtime/license closure per target. |
| CLIB09 | CrispLib; CLIB01/02 | **Portable/extended C providers.** Admit jsmn/inih first; then cJSON/fixed-point/graphics and named compression, filesystem, crypto, database candidates selectively. Pin licenses, target dialect, tests, security/resource limits and actual native/application-Wasm routes; optional provider disabled by default where inappropriate. |
| CLIB10 | ACK Pascal frontend + CrispLib; CLIB03 | **Pascal modules.** Inventory accepted syntax; source composition/external routines with source maps first; then true modular compilation, imports/exports, initialization order, interface checks and duplicate/cyclic errors. P0 remains usable independently. |
| CLIB11 | CrispLib Pascal + ACK; CLIB03/10 | **Third-party Pascal modules.** Start UnoLib/PicoMath/Ehrhardt slices after audit; then selected P1/P2/P3 libraries only with actual dialect/runtime, source, resource and licensing proof. Maintain list of refusals and required frontend features. |
| CLIB12 | ACK; W64/SC tasks | **C99 incremental.** Prioritized real candidate library blockers; strict C89 regressions, corpus, new feature tests, target-specific semantic probes and diagnostics. Exact64 stays coordinated with W64. No artificial deadline for full C99. |
| CLIB13 | CrispLib + toolchain packaging; CLIB01/02/03/06 | **SDK releases.** Versioned offline packages, exact profile/ABI/provider manifests, hashes, SBOM/notices, reproducible source-to-package, relocated sample, invalid/missing artifact refusals. Publish only verified rows; use immutable pins. |
| CLIB14 | Brickwright; CLIB06/07/13 | **IDE/consumer.** Library selection/download cache with user-controlled install, profile-aware autocomplete/docs, generated link options, examples, Run/Stop and source stepping across library calls. Offline replay, unsupported-profile rejection, no runtime dependency on unadmitted tools. |
| CLIB15 | CrispLib; every import/release | **Admission policy.** MIT original LICENSE, per-file inventory/notice/SBOM, transitive runtime proof, forbidden license and unknown-provenance refusal controls, reproducible packaging inventory. No import before this gate. |
| CLIB16 | CrispLib + ACK/Cowgol/CrispBASIC/CrispLogo | **Qualification tooling.** Stage-specific manifest and reports, reproducible target probes, baseline/one-module size deltas, no hidden allocation, deliberate over-budget/incompatible profile controls, CI selection. Reuse SC01/SC08 formats where possible. |
| CLIB17 | CrispLib + native/EM/Wasm owners; CLIB04/09/13 | **Native and browser interoperability.** Independently qualify rich C99/native/LLVM, standalone Wasm (freestanding/WASI/browser distinction) and Wasm-hosted EM routes; imports, worker lifecycle, offline execution, state reset, debug metadata and ABI refusal. Separate target/host/runtime closures. |
| CLIB18 | CrispLib; CLIB01/06/13 | **API stability and docs.** Document module usage per language and provider, version/deprecation policy, explicit capability queries, errors, resource limits, stable IDs, migration and example test coverage. Generated docs and actual signatures agree. |

### Implemented modules and acceptance for the next increment

The [decoder PR](https://github.com/CrispStrobe/CrispLib/pull/5) carries the five original modules. The [tokenizer PR](https://github.com/CrispStrobe/CrispLib/pull/6) builds on that revision and targets `main`. Each of the nine consumers has a JSON program and a program composing JSON with the original five. The [INI PR](https://github.com/CrispStrobe/CrispLib/pull/7) adds the seventh module. The [Q8.8 PR](https://github.com/CrispStrobe/CrispLib/pull/9) adds the eighth and brings standalone Pascal coverage to six modules. The [Base64 PR](https://github.com/CrispStrobe/CrispLib/pull/10) adds the ninth module and a seventh native Pascal implementation. [Encoder PR #11](https://github.com/CrispStrobe/CrispLib/pull/11) adds the tenth module and eighth native Pascal implementation.

**Next DateTime increment.** Implement Gregorian date validation for the existing civil-year domain. Use the qualified month-length routine in C and Pascal. Cover the first and last day of each month, day zero, one past month end, leap centuries and out-of-range years. Exercise all nine consumer calls and at least one combined program per language. Compare the full accepted domain against an independent calendar oracle, and measure archive extraction on EM22 and CP/M-80 before marking the operation complete.

| Work item | Evidence delivered | Remaining acceptance condition |
| --- | --- | --- |
| CLIB01/02/03 | Strict C89 and independent classical Pascal providers. All 65,536 octet pairs matched a host oracle. The decoder preserves output on errors, accepts exact in-place calls, and reports the written count. Unreferenced decoder archives preserve baseline image bytes on seven executed routes. | Measure worst observed stack and adapter workspace separately from linked image growth. |
| CLIB04/05 | The INI adapters preserve byte widths and error results in seven ACK guest routes and nine Cowgol routes. The composed programs call the previous modules in the same process. Direct C probes measured the EM22 and CP/M stack with the input and output in static storage. | Measure stack costs with adapter-local buffers and qualify larger per-language block profiles only when an application needs them. |
| CLIB06/16 | The ACK schema generates the Q8.8 foreign declarations alongside the previous APIs. CI checks the two-buffer calls, output storage, status and written length. Each catalog module has nine consumer rows. The Base64 encoder and decoder, CRC-8, GCD, Q8.8, hex, PRNG, JSON and INI records include hashes of provider inputs. | Extend those dependency fingerprints to CRC, search and sort when next qualifying their providers. |
| CLIB14/17 | The supplier workflows pin the installed BASIC, Logo and Brickwright revisions. Compiled and interpreted programs read INI settings, and both Brickwright console languages return whole strings from the offline Wasm provider. | Qualify interactive IDE installation, library selection and source stepping. |
| CLIB09/15 | The jsmn and inih inventories verify pinned sources, original MIT or BSD notices and reversible portability edits. The INI tests verify the absence of external dependencies from the freestanding object and check notice retention in the deployed browser and worker packages. | Assemble an SDK-wide SBOM and check the full distribution inventory, including toolchain-injected code, before issuing a release. |

For a new portable module, add a descriptor under `abi/modules` and a qualification inventory under `abi/qualification`. Give each of the nine consumers a callable API, an executable fixture and a replay. Check the declared input domain, error behavior, a missing provider on linked routes, and a program composing the new module with existing ones. Record actual target and provider choices, declare resource limits, and update the catalog after the consumer programs execute. A hardware-specific API can instead exercise a documented unsupported-capability result on machines that lack the service.

**Downstream adoption.** The CRC frontend changes are in [CrispBASIC #92](https://github.com/CrispStrobe/crispbasic/pull/92), [CrispLogo #36](https://github.com/CrispStrobe/CrispLogo/pull/36) and [Brickwright #2288](https://github.com/CrispStrobe/brickwright/pull/2288). The follow-on search changes are in [CrispBASIC #93](https://github.com/CrispStrobe/crispbasic/pull/93), [CrispLogo #37](https://github.com/CrispStrobe/CrispLogo/pull/37) and [Brickwright #2289](https://github.com/CrispStrobe/brickwright/pull/2289). Each targets its corresponding CRC integration branch.

The sort consumer PRs build on their respective search branches: [CrispBASIC #95](https://github.com/CrispStrobe/crispbasic/pull/95), [CrispLogo #38](https://github.com/CrispStrobe/CrispLogo/pull/38) and [Brickwright #2295](https://github.com/CrispStrobe/brickwright/pull/2295).

The PRNG revisions add a single explicit-state call to [CrispBASIC #96](https://github.com/CrispStrobe/crispbasic/pull/96), [CrispLogo #39](https://github.com/CrispStrobe/CrispLogo/pull/39) and [Brickwright #2297](https://github.com/CrispStrobe/brickwright/pull/2297). Each builds on the corresponding sort integration. The [API guide](docs/prng.md) gives the callable form for each consumer, and the [execution report](reports/2026-12-05/README.md) identifies the tested downstream revisions.

**ACK compiler follow-up.** Qualify a backend correction for materialized signed comparisons on the 8080. The reproducer returns `a > b` for both operand orders of −32768 and 32767. Require correct results on the existing 8080 runner and compare branch and value-producing forms before changing CrispLib's guarded comparison. [Pinned lowering and measurements](docs/sort-ack-cowgol.md#executed-coverage)

**Bounded jsmn profile (CLIB09/15/16).** The 127-byte, 12-token profile exposes counts and field inspection in all nine consumers and a caller-owned span table in C. The 27 shared cases include exact capacity, insufficient capacity, maximum nesting, incomplete input and upstream grammar extensions. Each frontend uses the C implementation. The [API guide](docs/json.md) records its grammar and storage. The [execution report](reports/2026-12-05/json.md) records composition, archive costs and worker builds.

**Bounded INI lookup (CLIB09/15/16).** Supplier [PR #7](https://github.com/CrispStrobe/CrispLib/pull/7) builds on the tokenizer branch. The [contract](docs/ini.md) defines first-match lookup, comments, case, capacities, error precedence and the 127-byte request. The [archive and stack probes](docs/ini-ack-cowgol.md) measured unchanged unused images, a 1,112-byte increase on EM22 and a 2,649-byte increase on CP/M-80. The directly called CP/M C application peaked at 318 stack bytes on the exercised paths. Per-frontend stacks, physical boards and unrestricted INI files remain separate qualification work.

**Scalar resource follow-up (CLIB08/16).** On EM22 and CP/M-80, instrument peak stack for the GCD caller and its division helper with both zero inputs and the longest remainder sequence in the 15-bit profile. Compare a no-call baseline and retain the toolchain, method, high-water mark and margin with the existing linked-image measurements.

**Signed Q8.8 multiplication (CLIB02/03/05).** The C89 provider and independent P0 Pascal routine implement nearest rounding with ties away from zero and saturation. The host C oracle covers all ordered pairs. A second oracle covers all fractional-byte pairs in four signed configurations on EM22 and EM44. The direct-call CP/M-80 probe added 582 image bytes and 30 measured stack bytes. [API](docs/q8.md) · [Qualification and consumer revisions](reports/2026-12-05/q8.md)

**Bounded Base64 decoding (CLIB02/03/05/16).** The [API](docs/base64.md) specifies canonical padding, short destinations, exact in-place decoding and failure preservation. The direct C application on CP/M-80 grew by 1,273 image bytes, and its observed stack rose from 22 to 62 bytes. [Replays and measurements](reports/2026-12-05/base64.md)

**Streaming CRC-8/SMBUS (CLIB02/03/05/16).** All nine consumers executed the checked byte-step API. The C and standalone Pascal providers matched all 65,536 transitions against polynomial long division. On CP/M-80, selecting the module added 161 image bytes and 18 bytes of measured stack. The [report](reports/2026-12-05/crc8.md) gives the companion PRs, installed revisions and reproducing commands.

**Canonical Base64 encoding (CLIB02/03/05/16).** Each consumer can encode bytes, check the exact wire text, feed it to the strict decoder and use the recovered bytes. The host oracle covers every one- and two-byte input. An EM22 probe checks the first unrepresentable length. Unused archives preserve the measured guest images byte for byte. The direct CP/M-80 application grew by 1,061 bytes and used 60 bytes of stack including its caller. [API and status precedence](docs/base64_encode.md) · [Target and frontend evidence](reports/2026-12-05/base64_encode.md)

**Lowercase hexadecimal output (CLIB02/03/05/16).** The [encoder](docs/hex_encode.md) implements two ASCII digits per byte, exact in-place expansion, capacity checks and failure preservation. All nine public entry points executed a round trip through the existing decoder. Pascal-P5 also reproduced the standalone Pascal vectors and round trip natively and in disconnected Chromium. [Report and consumer revisions](reports/2026-12-05/hex_encode.md) · [Supplier PR #20](https://github.com/CrispStrobe/CrispLib/pull/20)

**16-bit population count (CLIB02/03/05/16).** The two-octet API covers the full unsigned word domain on signed 16-bit frontends. All nine catalog consumers passed their executable callers. The host C and both ACK Pascal providers passed exhaustive comparisons. [Pascal-P5](reports/2026-12-05/popcount16-p5.md) reproduced the edited caller on native EM44 and in disconnected Chromium. The CP/M application added 195 image bytes and 16 measured stack bytes. [API](docs/popcount16.md) · [Consumer pins and target measurements](reports/2026-12-05/popcount16.md)

**Next qualification increment (CLIB13/16).** Use the hex encoder and decoder as a small offline SDK installation test. Package their two C89 source files, public headers, licenses, descriptor and standalone Pascal sources. Rebuild a two-byte round trip in a relocated directory using only those packaged inputs, verify deterministic contents, and exercise missing-provider and altered-file diagnostics. Link the results to the release manifest before extending this packaging test to other codecs.

### Execution order and first vertical slice

- **M0 — foundation:** CLIB15/01/16/06 (schema and minimal probes), repository structure, build fixtures, documented upstream review queue. Link the canonical ACK shared roadmap with no unproved claims.
- **M1 — two cores:** CLIB02 + CLIB03 in parallel. First CRC-16/CCITT-FALSE fixture, expected `29B1` for `123456789`, plus empty/high-byte/chunked inputs and bounded failures. Execute native Pascal-only and C-only variants. Record incremental image/RAM costs.
- **M2 — interoperability:** CLIB04 full EM44 then EM22 and one native route; CLIB05/06 incrementally (Cowgol, compact BASIC, compact Logo, then Modula-2 and ACK BASIC). Confirm a library is actually linked/called, not duplicated in a fixture or faked by a host stub. Next sort/buffer/fixed-point tests. Keep language-specific rich routes independent.
- **M3 — embedded:** CLIB07/08, small provider slice and physical/emulated evidence per part, with strict resource budgets. CLIB10 Pascal modules and CLIB12 ACK C99 slices progress in parallel according to real blockers.
- **M4 — useful SDK:** CLIB09/11/13/17/18, selective library admission, release offline packages with qualified capability rows, independent desktop/EM/Wasm routes. Then CLIB14 Brickwright consumer integration; small early metadata/IDE pilot is permitted without declaring complete integration.

Use separate supplier and consumer PRs when compiler changes have different owners or release schedules. Save each working increment to GitHub. At each milestone, record the exact PR or commit and the execution evidence.

## 13. Initial acceptance checklist

- [x] Repository identity confirmed as new CrispLib, distinct from CrispLibCat; no former-project overwrite.
- [ ] Original MIT license and third-party admission policy established; zero unreviewed production dependencies.
- [ ] Strict C89 public headers compile with actual ACK and modern C89/C99/C11 modes, capability guards tested.
- [x] Native Pascal-only first module executes with actual ACK Pascal, no C implementation dependency.
- [x] Shared C first module links and executes via Pascal with independent known-answer and negative tests in EM44 and EM22.
- [ ] One language-independent schema generates reproducible bindings and docs; unrepresentable types refused.
- [ ] Per-module image, data, BSS, stack and heap evidence; unused modules excluded and constrained failures predictable.
- [ ] Each published target/route has evidence, source/tool/runtime identities, notices, reproducible/offline sample and version/ABI refusal tests.
- [ ] Initial hardware and simulation providers produce independently checked behavior, unsupported operations fail visibly.
- [ ] Related repositories and Brickwright adopt pinned, qualified supplier artifacts; no duplicate implementation or conflicting roadmap.

