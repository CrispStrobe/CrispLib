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
interpreter and rich compiler also check fractional numeric arguments.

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
The restricted browser interpreter has a different syscall interface.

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

The local replay used Clang 19.1.7, the Linux ACK SDK at
`734ac2999c30323dda7d699130ee4fa4abbd3ff5`, BBCSDL sources at
`6c302988ee2a08c5f9a65fa3eb8e76bcacc6079f`, and Emscripten 4.0.23.
Logo's vector suites use one procedure per case. Putting every case inline in
one unoptimized top-level body corrupted the CP/M output with ACK's stock
512-byte stack. The procedure-based suite runs on the stock configuration.
Actual stack and heap high-water measurements for these callers remain open.

The CI workflow replays the six Linux host routes. Optional cross runs require
the named local tools. Browser interpreter bindings, physical boards, Windows
and macOS need their own execution receipts. Context in the BASIC patch is
BSD-3-Clause and context in the Logo patch is MIT. Their upstream license texts
are included alongside each patch as `LICENSE.frontend`. The executable compiler,
the interpreter source tree and the linked test applications are external
qualification inputs and are not part of the CrispLib source distribution.
