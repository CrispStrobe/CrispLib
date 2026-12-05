# Bounded signed-16 sorting in BASIC and Logo

Both languages sort a zero-based half-open range in ascending signed order.
The logical count is at most 32767. They check all logical elements before
writing any of them. Empty ranges succeed. Invalid bounds or a bad element
set the status to 1 and preserve the input. Success sets it to 0. Both
use stable insertion sort with constant auxiliary slots for indexed storage.
The C-backed implementations use the same ordering primitive as the C buffer
sort. The language performs indexing and writes in its own storage model.

## CrispBASIC

Create a one-dimensional integer array `cldata%()` and set its logical count
in `cln%`. Set `clfirst%` and `cllimit%` and call `GOSUB 62000`. Read
`clstatus%` afterward. The routine also checks the actual declared dimension.
BBC BASIC includes the upper bound in DIM. The compact compiler has a separate
static array limit of 8192 elements. Practical capacities depend on the target.

```basic
10 DIM cldata%(3)
20 cldata%(0)=9:cldata%(1)=7:cldata%(2)=-32768:cldata%(3)=-3
30 cln%=4:clfirst%=1:cllimit%=3:GOSUB 62000
40 PRINT ;cldata%(1)
50 END
```

The example prints −32768. Append `bindings/basic/sort.bas` and one provider.
Reserve lines 62000–62420 and scratch variables `cli%`, `clj%`, `clleft%`,
`clright%`, and `clshift%`. Numeric assignments to integer variables follow
the host language's ordinary conversion rules.

| Route | Provider |
| --- | --- |
| Compiled rich C99 or compact C89 | Append `sort-compiled.bas`, emit C with `--allow-crisplib-sort`, and link the SDK's `c/core/sort.c` |
| Native Linux x86-64 BBCSDL | Append `sort-interpreter.bas` and preload the shim built from `sort-interpreter.c` and `c/core/sort.c` |
| Stock restricted browser BBCSDL | Append `sort-standalone.bas` for comparison in BASIC source |

## CrispLogo

Call `clsort count first limit` after defining `clsortread index` and
`clsortwrite index high low`. Supply the actual number of readable and writable
elements. The reader assigns `clhigh` and `cllow` in the caller. The writer
updates one indexed element. Each signed i16 is represented as a signed high
byte (−128 through 127) and an unsigned low byte (0 through 255).
The compact route can represent −32768 as the pair `[-128 0]`. Accessors
must be stable and provide the declared storage for the duration of a call.

Rich Logo can use `bindings/logo/sort-list.lgo` together with `sort.lgo`.
It builds a new list in `clsorted` and preserves the caller's list. This
adapter rebuilds the immutable list on a write and requires additional time
and space compared with caller-provided mutable slots. It checks every pair's
shape, numeric type, integrality, and bounds.

```logo
make "values [[0 9] [0 7] [-128 0] [-1 253]]
clsortlist :values 1 3
print :clstatus
print :clsorted
```

An opted-in host compiler and interpreter use `-DCRISPLIB_SORT_ROOT="$SDK"`.
Both generated dialects link `c/core/sort.c` with `-I"$SDK" -I"$SDK/include"`.
The browser Wasm builder accepts `--with-crisplib-sort`. Stage
`bindings/logo/{sort-interpreter.c,sort-arguments.h,search-number.h}`,
`c/core/sort.c` and `include/crisp/{types.h,search.h,sort.h}` under
`core/crisplib`, preserving the `include/crisp` subtree. The replay checks
all seven inputs against the Wasm build receipt before running the worker.

## Reproduction

Use the pins and prerequisite patches described in [the search guide](search-basic-logo.md).
After the CRC and search patches, apply `bindings/<language>/sort-frontend.patch`.
The replay applies all patches automatically to temporary copies of local
checkouts. It uses the same compiler, SDK, emulator and Chromium options as
the search replay. All CP/M sort applications use the per-application 4096-byte
stack startup. The twelve shared vectors are split across four small guest
programs. Each checks every resulting element, including those outside the
requested range. The additional examples cover invalid inputs and bounds.

```sh
python3 tools/test-sort-basic-logo.py --basic "$BASIC" --logo "$LOGO"
python3 tools/test-sort-basic-logo.py --browser --basic "$BASIC" --logo "$LOGO" \
    --basic-wasm "$BASIC/.build/wasm" --emcc "$EMCC"
```

Add `--combined` to either host or browser command to run a program that sorts
the two signed extrema, looks up −32768 in the resulting data, and computes
the CRC-16 of `123456789`. The replay enables the three compiler options
together. The Logo worker build verifies all fourteen staged SDK files against
its build receipt. The ordinary sort vectors continue to run with sort alone.
