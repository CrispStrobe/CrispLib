# Explicit PRNG state in CrispBASIC and CrispLogo

Both reporters advance one caller-owned state using the first component of
Wichmann–Hill. Start with an integer from 1 through 30268 and store the
return value for the next call. Calling twice with the same seed returns
the same answer. A seed of 1 starts the sequence 171, 29241, 5826, 27638,
4134, 10727. Separate variables give independent positions in that sequence.

## CrispBASIC

```basic
10 s%=1
20 FOR i%=1 TO 6:s%=FNclprngnext(s%):PRINT ;s%:NEXT
30 END
```

| Route | How to supply the reporter |
| --- | --- |
| Rich C99 or compact C89 | Compile with `--emit-c --allow-crisplib-prng`, or pass `allowCrispLibPrng: true` to `compileSource`. Link the emitted C with `c/core/prng.c` and include both the SDK root and its `include` directory. |
| Native Linux x86-64 BBCSDL | Append `bindings/basic/prng-interpreter.bas`. Preload a shared object built from `bindings/basic/prng-interpreter.c` and `c/core/prng.c` with `-I"$SDK/include"`. Add `-DCL_BBCSDL_CLANG_DISPATCH` for the Clang-built interpreter's SYS calling convention. |
| Restricted browser BBCSDL | Append `bindings/basic/prng-standalone.bas`. This BASIC function implements the recurrence with BBC BASIC arithmetic. |

The compiled binding checks the full BASIC integer before narrowing it to
a target C `int`. For example, 65537 returns 0 on EM22 and CP/M-80.
The rich compiler and both interpreters also return 0 for fractional
numeric arguments. The compact compiler's portable-integer profile accepts
integer programs. Strings follow the ordinary BASIC numeric type-error path.
When composing numbered programs, give each appended BASIC function its own
line numbers after the main program's `END`.

## CrispLogo

```logo
make "s 1
repeat 6 [make "s clprngnext :s print :s]
```

Build the host interpreter and compiler with `-DCRISPLIB_PRNG_ROOT="$SDK"`.
Both `logoc --target c89` and `logoc --target c99` emit calls to the SDK
provider. Link `c/core/prng.c` with the generated program, using
`-I"$SDK" -I"$SDK/include"`. The native and browser interpreters also call
the C provider.

For the browser builder, stage `c/core/prng.c`, `bindings/logo/prng-interpreter.c`
and `bindings/logo/prng-number.h` by basename in `core/crisplib/`. Copy
`include/crisp/prng.h` under that directory, preserving its relative path.
Run `scripts/build_wasm.py --with-crisplib-prng`. The replay checks all four
input hashes in the browser build receipt.

Each representable out-of-range integer returns 0. The interpreter and rich
compiler also return 0 for 65537 and 1.5. Compact Logo source requires exact
integers from −32767 to 32767 and diagnoses larger or fractional literals
at compile time. This range includes every valid PRNG state. Numeric words
use the normal numeric conversion for each Logo dialect.

## Reproduction

The test creates temporary checkouts of the pinned frontends and applies
the CRC, search, sort and PRNG patches. The local repositories supplied as
`BASIC` and `LOGO` must contain the revisions used by the
[BASIC and Logo workflow](../.github/workflows/basic-logo.yml).
The workflow also gives the toolchain and interpreter build commands.

```sh
for mode in single combined; do
  option=""
  if [ "$mode" = combined ]; then option="--combined"; fi
  python3 tools/test-prng-basic-logo.py $option --basic "$BASIC" --logo "$LOGO" \
    --basic-native "$BASIC_NATIVE" --clang-dispatch --emcc "$EMCC" \
    --ack-sdk "$ACKDIR" --ack-boot "$ACKDIR/share/ack/cpm/boot.s" \
    --i386-runner "$QEMU_I386" --cpm-runner "$ACK_CPM_EMU"
  python3 tools/test-prng-basic-logo.py $option --browser \
    --basic "$BASIC" --logo "$LOGO" --basic-wasm "$BASIC_WASM" --emcc "$EMCC"
done
```

The single-module run checks 18 shared vectors, repeatable state progression,
and refusal to link generated C when the provider is missing. Its CP/M
applications use the stock 512-byte startup stack. The combined application
sorts two signed extrema, finds −32768, computes CRC-16 of `123456789`, and
uses the resulting 10673 as the PRNG seed to obtain 8943. That larger
application uses the 4096-byte CP/M startup already used for sort.

The proposed downstream revisions are [CrispBASIC #96](https://github.com/CrispStrobe/crispbasic/pull/96)
and [CrispLogo #39](https://github.com/CrispStrobe/CrispLogo/pull/39).
