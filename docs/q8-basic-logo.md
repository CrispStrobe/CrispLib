# Q8.8 multiplication in BASIC and Logo

CrispBASIC exposes `FNclq8mul(a,b)`. CrispLogo exposes `clq8mul a b`.
Each argument is a raw signed 16-bit integer in units of 1/256. A program
that multiplies raw 384 by raw 384 receives 576. The represented calculation
is 1.5 × 1.5 = 2.25. Raw −1 times 128 produces −1 at the exact negative
half step. Raw 32767 times −32768 produces the saturated result −32768.

| Route | Enable and call |
| --- | --- |
| BASIC rich C99 and compact C89 | Pass `--allow-crisplib-q8 --emit-c`, add the SDK root and its `include` to the C include path, and link `c/core/q8.c`. |
| Native BBCSDL BASIC | Append `bindings/basic/q8-interpreter.bas` to the program. The wrapper reserves lines 57200–57270 and calls the matching `bindings/basic/q8-interpreter.c` native SYS adapter. Link that adapter against `c/core/q8.c`. |
| BASIC browser interpreter | Build with `CRISPLIB_Q8_ROOT` pointing to this SDK. Runtime staging and the headless HTML bundler check the provider hashes and install the MIT notice. |
| Native Logo, rich C99 and compact C89 | Configure with `-DBUILD_FOR_HOST=ON -DCRISPLIB_Q8_ROOT=/path/to/CrispLib`. For emitted applications, use the same include paths and provider source as compiled BASIC. |
| Logo browser interpreter | Stage `include/crisp/{q8,search,types}.h`, `c/core/q8.c`, `bindings/logo/q8-{interpreter.c,number.h}` and `LICENSE` under `core/crisplib` with their relative paths. Build with `--with-crisplib-q8`. Package the verified runtime with `scripts/package_browser.py`. |

Both languages reject fractional and out-of-range raw arguments. Compact BASIC
accepts signed 32-bit integer computations, so its wrapper checks both
operands before narrowing. The ordinary compact Logo range is −32767 through
32767. A Q8 call enables −32768 throughout the generated application's integer
values. This requires an `int` able to store it. Out-of-range and fractional
numeric literals are rejected when the compact compiler reads the program.
The range also applies to decimal numeric words and computed values.

The [BASIC example](../tests/q8-basic/multiply.bas) and
[Logo example](../tests/q8-logo/multiply.lgo) each print 576, −1 and −32768.
The [replay](../tools/test-q8-basic-logo.py) runs those programs, all 36
shared vectors and argument rejection controls. The composed program uses
the byte read by the INI lookup as an operand. The eight-module program
prints 33 for `65 × 128 / 256`.

The qualified installed revisions are [CrispBASIC #102](https://github.com/CrispStrobe/crispbasic/pull/102)
and [CrispLogo #45](https://github.com/CrispStrobe/CrispLogo/pull/45).
The frontend patches apply to BASIC `40233d2d73f7c46ef8c4484c5a74bf4d09b76368`
and Logo `c246620e6b16518bcfe081160d1c0cd4b08280cb` respectively.
CI checks both patches against the installed sources, runs the native
interpreters, builds host C99/C89 and WASI applications, runs ACK EM22,
EM44, Linux i386 and CP/M-80 guests, and exercises the packaged interpreters
in fresh Chromium workers.
