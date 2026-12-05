# Hexadecimal decoding in CrispBASIC and CrispLogo

The portable entry points decode pairs of ASCII codes into bytes. They return
status 0 and the number of bytes written on success. Status 1 covers an invalid
length or digit. Status 2 means the destination is too short for valid input.
Both errors return zero written bytes and preserve the destination. See the
[shared contract and vectors](hex.md) for examples.

## CrispBASIC

Reserve lines 60000–60510 for the decoder and use `GOSUB 60000`. Supply the
source array `clhexsrc%()`, its logical length `clhexlen%`, the destination
array `clhexdst%()` and its logical capacity `clhexcap%`. Both arrays must be
dimensioned. Length and capacity are in 0–32767 and must fit their respective
arrays. Results are in `clstatus%` and `clwritten%`. The routine also uses
`clhexn%` and `clhexi%` as scratch variables. A zero-length input succeeds
with a zero logical capacity.

```basic
10 DIM clhexsrc%(1),clhexdst%(0)
20 clhexsrc%(0)=65:clhexsrc%(1)=102
30 clhexlen%=2:clhexcap%=1:GOSUB 60000
40 PRINT ;clstatus%;",";clwritten%;",";clhexdst%(0)
50 END
```

Append `bindings/basic/hex.bas` to the program. On compiled routes the
`--allow-crisplib-hex --emit-c` option enables the digit-pair reporter.
Compile the generated source with the SDK root and its `include` directory
on the include path, and link `c/core/hex.c`. Use
`--numeric-profile portable-integer` for compact C89. The compiler omits the
header when the reporter is unused. The standalone scalar call
`FNclhexpair(65,102)` returns 175.

On native BBCSDL, also append `bindings/basic/hex-interpreter.bas` and load
the SYS shim built from `bindings/basic/hex-interpreter.c` and `c/core/hex.c`.
The Clang-built interpreter uses `-DCL_BBCSDL_CLANG_DISPATCH` on the shim.
In the restricted browser interpreter, append `bindings/basic/hex-standalone.bas`
instead. This provider implements the checked conversion in BASIC.

## CrispLogo

Include `bindings/logo/hex.lgo` and define two Logo procedures for the
application's storage. `clhexread :index` reports the integer ASCII code at a
zero-based source index. `clhexwrite :index :byte` writes an output byte at a
zero-based destination index. Call `clhexdecode length capacity` after
initializing storage. `:clstatus` and `:clwritten` hold the result. The
following program decodes the two characters in `Af`.

```logo
to clhexread :i
  if :i = 0 [output 65]
  output 102
end
to clhexwrite :i :byte
  make "decoded :byte
end
clhexdecode 2 1
print :clstatus
print :clwritten
print :decoded
```

Keep the source stable during both passes, and make the accessors cover the
declared lengths. The decoder checks the entire input before calling
`clhexwrite` and only writes indices below `:clwritten` on success. The
application owns its actual storage and the two accessors. Separate buffers or
a forward in-place decode starting at the same index satisfy the contract.
Partial overlap is outside this accessor interface. Use numerical inputs
0–32767 for length and capacity; `clhexcount` checks their integrality.
`clhexpair 65 102` reports 175 and an invalid pair reports −1.

Configure the host interpreter and compiler with
`-DBUILD_FOR_HOST=ON -DCRISPLIB_HEX_ROOT="$SDK"`. Link the generated C89 or
C99 program with `c/core/hex.c` and the same two include paths as BASIC.
The browser builder accepts `--with-crisplib-hex`; its build receipt includes
the C provider, interpreter adapter, argument checks and public headers.

## Reproduction

Run `tools/test-hex-basic-logo.py` with the same native and browser tools as
the [earlier frontend modules](prng-basic-logo.md). The default replay applies
the supplier patches to the pinned initial checkouts. Pass `--installed` to
execute the supplied frontend checkout's own HEAD. Add `--combined` to call
hex, CRC-16, search, sort and PRNG in one application. Add `--browser` for
the Chromium worker interpreters.

The executable checks cover the 18 shared vectors, untouched output guards,
a missing compiled provider, and rich-only rejection of fractional and wide
numeric values. For each language the routes are the native interpreter,
host C99, host compact C89, Node/WASI, ACK EM22, ACK EM44, Linux i386,
CP/M-80 and a Chromium interpreter worker. The CP/M-80 replay reserves
4,096 stack bytes in the application startup.

Downstream frontend source and compiler options are in
[CrispBASIC #97](https://github.com/CrispStrobe/crispbasic/pull/97) and
[CrispLogo #40](https://github.com/CrispStrobe/CrispLogo/pull/40).
