# Signed 16-bit lower bound in BASIC and Logo

Both bindings search a sorted prefix in ascending signed order. The position is
zero-based. Equal keys select the first duplicate. An absent key returns its
insertion position, which can equal the logical length. The separate found flag
is 1 for a match and 0 for a miss. Empty input returns position 0 and found 0.
The range from −32768 through 32767 is supported on every qualified route.

The language owns its data and reads one element per probe. The C-backed routes
call `cl_search_midpoint` and `cl_i16_search_step` from `c/core/search.c`.
Those are the same two operations used by the contiguous C provider.
This preserves native indexing without copying an interpreter array or
depending on its memory layout. Sorted order and stable values during a call
are caller preconditions. The search checks the elements it reads. A bad
numeric input or out-of-range element encountered during a probe yields
position −1 and found 0. Language-level type errors can still arise from a
caller that supplies an inappropriate type to a numeric reporter.

## BBC BASIC

Place data in the one-dimensional integer array `cldata%()`. Set `cln%` to
the number of elements to search and `clkey%` to the key. Call `GOSUB 64000`
and read `clindex%` and `clfound%`. The binding checks the requested count
against both the array's actual dimension and the common count limit of
32767. BBC BASIC's `DIM cldata%(3)` allocates **four** elements. The compact
compiler limits a static array to 8192 elements, and guest RAM can impose a
smaller practical limit. Inputs use integer variables, so assigning a
fraction to one uses BASIC's own integer conversion before the search starts.

```basic
10 DIM cldata%(3)
20 cldata%(0)=-32768:cldata%(1)=-3:cldata%(2)=-3:cldata%(3)=32767
30 cln%=4:clkey%=-3:GOSUB 64000
40 PRINT ;clindex%;",";clfound%
50 END
```

This prints `1,1`. Keep the application's numbered lines below 64000 and
append `bindings/basic/search.bas`, followed by one provider from the table.
The subroutine uses the global scratch variables `cllo%`, `clhi%`, `clmid%`,
`clnext%` and `clsample%`.

| Provider file | Runtime | Implementation |
| --- | --- | --- |
| `search-compiled.bas` | Rich C99, compact C89 and their target programs | Calls the two opted-in functions emitted by CrispBASIC and linked to the C provider |
| `search-interpreter.bas` | Native Linux x86-64 BBCSDL | Calls two named integer SYS functions in the preloaded adapter |
| `search-standalone.bas` | Stock restricted Chromium interpreter | Performs the same midpoint and comparison steps in three lines of ordinary BASIC |

Set `SDK` to the absolute SDK checkout and `BASIC` to a clean consumer checkout
at `607e95dde7c47a33eaa050f81e917cf92b1635ff`. Apply the two patches once.
The module-specific flag controls the search dependency independently of CRC.

```sh
git -C "$BASIC" apply "$SDK/bindings/basic/frontend.patch"
git -C "$BASIC" apply "$SDK/bindings/basic/search-frontend.patch"
cat "$SDK/tests/search-basic/lower-bound.bas" "$SDK/bindings/basic/search.bas" \
    "$SDK/bindings/basic/search-compiled.bas" > lookup.bas
node "$BASIC/bin/crispbasic.mjs" compile lookup.bas --allow-crisplib-search --emit-c -o lookup.c
clang -std=c99 -I"$SDK" -I"$SDK/include" lookup.c "$SDK/c/core/search.c" -lm -o lookup
./lookup
```

For compact C, add `--numeric-profile portable-integer` and use `-std=c89`.
For the native interpreter use `search-interpreter.bas` in the concatenation.
Build `bindings/basic/search-interpreter.c` and `c/core/search.c` together
with `-shared -fPIC -I"$SDK/include"`. Supply the resulting absolute path in
the interpreter process's `LD_PRELOAD`. Add `-DCL_BBCSDL_CLANG_DISPATCH`
when the interpreter was built with Clang. The replay performs these steps.

## Logo

The rich routes (host interpreter, generated C99 on the host and under Node/WASI, and the browser interpreter)
accept ordinary Logo lists through `bindings/logo/search-list.lgo`. Each item
is a pair of a signed high byte (−128…127) and an unsigned low byte (0…255).
A pair represents `high * 256 + low`. Thus `[-128 0]` represents −32768,
`[-1 253]` represents −3, and `[127 255]` represents 32767. Keeping the
bytes separate lets compact Logo handle the signed minimum even though a
compact scalar can only range from −32767 to 32767.

```logo
cllowerboundlist [[-128 0] [-1 253] [-1 253] [127 255]] -1 253
print :clindex
print :clfound
```

This prints 1 twice. Prepend `bindings/logo/search.lgo` and then
`bindings/logo/search-list.lgo` to that caller. For a compact program,
supply a reader directly, as in `tests/search-logo/lower-bound.lgo`. This
also works in rich Logo for other indexed storage. The reader receives a
zero-based index and assigns both `clsamplehi` and `clsamplelo` in its caller.
A lookup calls `cllowerbound length capacity keyhi keylo`. The caller must
supply the actual readable capacity. The procedure enforces
`0 <= length <= capacity <= 32767` before reading. Compact Logo rejects a
scalar literal of 32768 at compile time. The list adapter derives its actual
capacity with `count` and checks the shape and numeric bytes of each item it
reads. Use exactly one definition of `clsearchread` per program.

The following builds and runs the portable reader example with the C provider.
Set `LOGO` to the consumer checkout at `df8f7d521f8d43fb8a05ca278546bf44097bc55d`.
The browser patch supplies the option infrastructure on this revision. The
search module enables its own reporters with `CRISPLIB_SEARCH_ROOT`.

```sh
git -C "$LOGO" apply "$SDK/bindings/logo/frontend.patch"
git -C "$LOGO" apply "$SDK/bindings/logo/browser.patch"
git -C "$LOGO" apply "$SDK/bindings/logo/search-frontend.patch"
cmake -S "$LOGO" -B build-search -DBUILD_FOR_HOST=ON -DCRISPLIB_SEARCH_ROOT="$SDK"
cmake --build build-search --target logo logoc
cat "$SDK/bindings/logo/search.lgo" "$SDK/tests/search-logo/lower-bound.lgo" > lookup.lgo
build-search/logo lookup.lgo
build-search/logoc --target c89 lookup.lgo -o lookup.c
clang -std=c89 -I"$SDK" -I"$SDK/include" lookup.c "$SDK/c/core/search.c" -lm -o lookup
./lookup
```

For stock Logo hosts without the optional reporters, also prepend
`bindings/logo/search-standalone.lgo`. This source-only implementation
computes the midpoint and signed comparison using the compact exact-integer
subset. The replay checks it separately in a default host interpreter. The
primary compiler, native interpreter and browser tests all use C-backed Logo.

The browser build accepts `scripts/build_wasm.py --with-crisplib-search`.
The replay stages the following inputs beneath the consumer's `core/crisplib`
directory, compiles the two translation units, checks all six source hashes
in the build receipt, then runs the resulting Wasm module in a browser worker.

| SDK input | Staged name relative to `core/crisplib` |
| --- | --- |
| `bindings/logo/search-interpreter.c` | `search-interpreter.c` |
| `bindings/logo/search-arguments.h` | `search-arguments.h` |
| `bindings/logo/search-number.h` | `search-number.h` |
| `c/core/search.c` | `search.c` |
| `include/crisp/search.h` | `include/crisp/search.h` |
| `include/crisp/types.h` | `include/crisp/types.h` |

## Qualification

Run the host replay from the SDK checkout. It creates temporary checkouts,
applies the exact patches and runs each generated application. Native,
rich and compact builds require a C compiler, CMake, Node and Python.

```sh
python3 tools/test-search-basic-logo.py --basic "$BASIC" --logo "$LOGO"
```

Add `--basic-native /path/to/crispbasic-native` and `--clang-dispatch` for a
Clang-built Linux x86-64 interpreter. Add `--emcc /path/to/emcc` for rich
WASI executables in Node. For the four compact ACK targets add
`--ack-sdk "$ACKDIR" --i386-runner /path/to/qemu-i386 --cpm-runner /path/to/cpmemu --ack-boot "$ACKDIR/share/ack/cpm/boot.s"`.
The CI setup stages the pinned ACK CP/M startup and the replay validates its
SHA-256. EM22 and EM44 run in the ACK EM interpreter, Linux i386 in QEMU
and the Intel 8080 program in the CP/M emulator.

ACK's stock CP/M startup reserves 512 bytes of C stack. The nine-case BASIC
example executes on that stock startup. The combined BASIC shared-vector
program exceeds the reservation. A single-element Logo search also exceeds
it because its reader and generated procedure frames coexist on the guest
stack. The replay rebuilds the pinned startup with a **4096-byte per-program
stack** for Logo and the larger BASIC suites. It preserves the original CP/M
link order and the installed SDK. This option consumes guest RAM and must be
reproduced by applications with the same stack requirements.

```sh
python3 tools/test-search-basic-logo.py --browser --basic "$BASIC" --logo "$LOGO" \
    --emcc /path/to/emcc --basic-wasm "$BASIC/.build/wasm"
```

The worker replay uses Python Playwright, Chromium, the pinned Logo Emscripten
4.0.23 toolchain, and the stock BASIC browser interpreter built with Emscripten
3.1.64. Pass `--chromium /path/to/chromium` to select an existing installation.
Every qualified runtime executes all twelve shared vectors as well as the
example and boundary checks. The Logo capacity fixture exercises a virtual
sequence of 32767 elements. The rich Logo suites also exercise the list adapter
with a first duplicate, empty list, malformed data and fractional inputs.
