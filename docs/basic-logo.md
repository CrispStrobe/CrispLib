# CRC-16 in CrispBASIC and CrispLogo

Both adapters pass integer bytes to the C89 provider in
`c/core/crc16.c`. Applications can process arbitrary binary data, including
NUL, without sharing language strings, borrowing an object pointer or allocating
a buffer. The module is enabled explicitly when configuring a host or generating
an application.

## BBC BASIC

Start the state at 65535. Each `FNclcrc16(state,octet)` returns an integer
in 0…65535. Numeric inputs must be integral and in range (0…65535 for the
state, 0…255 for the byte). A value outside those bounds returns −1 on the
qualified routes. The compact compiler admits whole numbers only. The
interpreter and rich compiler also check fractional numeric arguments. String
arguments raise BBC BASIC type mismatch (ERR 6). The first string argument
raises the error before evaluating the next argument. Compact C89 rejects
string expressions during compilation.

```basic
crc%=65535
FOR digit%=49 TO 57
crc%=FNclcrc16(crc%,digit%)
NEXT
PRINT ;crc%
END
```

The example prints 10673 (hexadecimal 29B1). Apply `bindings/basic/frontend.patch`
to a clean CrispBASIC checkout at `607e95dde7c47a33eaa050f81e917cf92b1635ff`
or use a downstream checkout containing that change. From its root:

```sh
node bin/crispbasic.mjs compile "$SDK/tests/basic/crc16.bas" --allow-crisplib-crc16 --emit-c -o lesson.c
clang -std=c99 -I"$SDK" -I"$SDK/include" lesson.c "$SDK/c/core/crc16.c" -lm -o lesson
./lesson
```

Set `SDK` to the absolute CrispLib checkout. Add `--numeric-profile portable-integer`
and compile with `-std=c89` for the compact host. Library callers can pass
`allowCrispLibCRC16: true` to `compileSource`. Compiled programs using the
function must link the provider. Programs that do not use it require no SDK header.

The native Linux x86-64 BBCSDL interpreter uses the original BBC BASIC function
in `bindings/basic/interpreter.bas`. Append it after the program's `END`.
The replay builds a small shared object from `bindings/basic/interpreter.c`
and the C provider, then supplies the absolute object path in `LD_PRELOAD` for
that interpreter process only. The BASIC wrapper checks the inputs and invokes
the adapter by name through BBCSDL's native SYS dispatcher. For an interpreter
built with Clang, build the adapter with `-DCL_BBCSDL_CLANG_DISPATCH` to match
the extra floating-point slots in that dispatcher. See the replay command below.
For the restricted browser interpreter, append `bindings/basic/standalone.bas`
after the program's `END` instead. It supplies the same function in portable
BBC BASIC and needs no external call. This route computes the checksum in
the interpreter; its results are checked independently against the shared vectors.

## Logo

Compact Logo can store integers from −32767 to 32767. Its CRC state therefore
uses two octets, starting at 255 and 255. The same source runs in the host
interpreter, rich compiler and compact compiler. Keep both old state bytes
until both new state bytes have been computed.

```logo
to feed :octet
  localmake "next.hi clcrc16hi :hi :lo :octet
  make "lo clcrc16lo :hi :lo :octet
  make "hi :next.hi
end
make "hi 255
make "lo 255
repeat 9 [feed 48 + repcount]
print :hi
print :lo
```

The output is 41 and 177 (hexadecimal 29 and B1). Each reporter calls the
real byte-update routine once and selects the requested result octet.
Each takes three integral byte values. Integer values outside 0…255 return −1.
Nonnumeric values are handled by the Logo evaluator's numeric-input diagnostic.
Each route converts all three inputs in order before returning −1 for a range
failure. For instance, an earlier value of 256 followed by a nonnumeric word
still produces the type diagnostic.
Each compiler retains its own dialect rules for numeric words and fractions.

Apply `bindings/logo/frontend.patch` to a clean CrispLogo checkout at
`df8f7d521f8d43fb8a05ca278546bf44097bc55d` or use a downstream checkout
containing that change. From its root:

```sh
cmake -S . -B build-crisplib -DBUILD_FOR_HOST=ON -DCMAKE_C_COMPILER=clang -DCRISPLIB_ROOT="$SDK"
cmake --build build-crisplib --target logo logoc
build-crisplib/logo "$SDK/tests/logo/crc16.lgo"
build-crisplib/logoc --target c89 "$SDK/tests/logo/crc16.lgo" -o lesson.c
clang -std=c89 -I"$SDK" -I"$SDK/include" lesson.c "$SDK/c/core/crc16.c" -lm -o lesson
./lesson
```

For rich generated C, use `--target c99` and `-std=c99`. The host configuration
registers the two interpreter primitives. The compiler includes the matching
SDK adapter in generated C only if a reporter occurs in the source.

## Browser interpreter build

The Logo browser uses its own Emscripten source inventory. Apply the host
frontend patch and `bindings/logo/browser.patch` to the pinned checkout.
Stage these SDK files in its source tree (the replay uses a temporary checkout):

| CrispLib source | Staged path in CrispLogo |
| --- | --- |
| `c/core/crc16.c` | `core/crisplib/crc16.c` |
| `bindings/logo/interpreter.c` | `core/crisplib/interpreter.c` |
| `bindings/logo/parts.h` | `core/crisplib/parts.h` |
| `include/crisp/{crc16.h,types.h}` | `core/crisplib/include/crisp/{crc16.h,types.h}` |

Run `python3 scripts/build_wasm.py --with-crisplib-crc16` with Emscripten
4.0.23 activated. The builder tracks the added C translation units and
transitive headers in its source-hash inventory and retains the existing
worker exports and fixed-memory profile. The end-to-end replay verifies
these five hashes against the SDK and loads the resulting runtime in Chromium.

## Replay and execution coverage

The replay clones the two pinned commits from local Git checkouts into a
temporary directory, applies the matching downstream patches, builds consumers
and compares actual output to the seven shared vectors in `tests/vectors/crc16.tsv`.
It also checks the runnable examples, including invalid scalar inputs. Each
native compiled route must fail to link when the real provider is omitted.

```sh
python3 tools/test-basic-logo.py --basic /path/to/crispbasic --logo /path/to/CrispLogo \
  --basic-native /path/to/crispbasic/.build/crispbasic-native
```

Use `--clang-dispatch` when the supplied interpreter was built with Clang.
Either checkout can be tested on its own. Add `--ack-sdk /path/to/ack` for full
EM22 and EM44, `--i386-runner /path/to/qemu-i386` for native i386 ELF and
`--cpm-runner /path/to/cpmemu` for 8080 COM. With an activated Emscripten SDK,
add `--emcc /path/to/emcc` for the standalone rich application Wasm route.

| Program execution | CrispBASIC | CrispLogo |
| --- | --- | --- |
| Linux x86-64 interpreter | BBCSDL native named SYS | Native registered reporters |
| Linux x86-64 compiled C99 and strict C89 | Rich and compact | Rich and compact |
| Full ACK EM22 and EM44 | Compact, model-specific console | Compact, ACK C startup |
| Linux i386, QEMU | Compact, static executable | Compact, static executable |
| CP/M-80, 8080 emulator | Compact, direct BDOS console | Compact, integer runtime |
| Node/WASI Preview 1 | Standalone compiled rich application | Standalone compiled rich application |
| Chromium interpreter worker | Restricted BBCSDL Wasm, native BASIC source provider | Compiled-in C provider, native Logo reporters |

The local replay used Clang 19.1.7, the Linux ACK SDK at
`734ac2999c30323dda7d699130ee4fa4abbd3ff5`, BBCSDL sources at
`6c302988ee2a08c5f9a65fa3eb8e76bcacc6079f`, and Emscripten 4.0.23.
Logo's vector suites use one procedure per case. Putting every case inline in
one unoptimized top-level body corrupted the CP/M output with ACK's stock
512-byte stack. The procedure-based suite runs on the stock configuration.
Actual stack and heap high-water measurements for these callers remain open.

The CI workflow configures the named native, emulated, WASI and Chromium
runs on pull requests and pushes to main. For local Chromium replay, install
Python Playwright, provide the stock CrispBASIC Wasm package, and run:

```sh
python3 tools/test-basic-logo-browser.py --basic /path/to/crispbasic --logo /path/to/CrispLogo \
  --basic-wasm /path/to/crispbasic/.build/wasm --emcc /path/to/emscripten-4.0.23/emcc
```

The local replay used real Chromium 151.0.7922.34 workers. The BASIC Wasm
package used its project-pinned BBCSDL revision and Emscripten 3.1.64.
Physical boards, Windows and macOS need their own execution receipts. Context in the BASIC patch is
BSD-3-Clause and context in the Logo patch is MIT. Their upstream license texts
are included alongside each patch as `LICENSE.frontend`. The executable compiler,
the interpreter source tree and the linked test applications are external
qualification inputs and are not part of the CrispLib source distribution.
