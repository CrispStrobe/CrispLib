# Lower bound in Cowgol

`ClI16LowerBound` searches a caller-owned ascending array of signed 16-bit
integers. It returns the status, the zero-based insertion position and a
found flag. Searching for a repeated key yields the position of its first
occurrence. An absent key greater than the last element yields the element
count. The wrapper calls the shared C implementation in `c/core/search.c`.

```cowgol
include "cowgol.coh";
include "search.coh";
var keys: int16[] := {-32768, -3, -3, 0, 42, 32767};
var status: uint8;
var position: uint16;
var found: uint8;
(status, position, found) := ClI16LowerBound(&keys[0], @sizeof keys, -3);
```

Here `status` is 0, `position` is 1 and `found` is 1. The pointer must refer
to at least `count` live elements of type `int16`. Cowgol's `@sizeof keys`
gives the element count. Use a shorter count to search a prefix or pass the
address of another element to search a slice. Sorting is the caller's
responsibility. A null pointer with count 0 succeeds with zero position and
found. A null pointer with nonzero count returns status 1 and zeroes both
result values.

Use one of `bindings/cowgol/cgen`, `bindings/cowgol/em44` or
`bindings/cowgol/em22` on the compiler's include path. On Cgen, include
`crisp/search.h` when compiling the generated application C, and link
the provider object. Build both with the same aliasing option to support
Cowgol's typed views of its workspace.

```sh
python3 "$COWGOL_SDK/bin/cowgol" --emit c -I bindings/cowgol/cgen \
  tests/search-cowgol/lower-bound.cow -o app.c
clang -std=c89 -pedantic-errors -O2 -fno-strict-aliasing -Iinclude \
  -c c/core/search.c -o search.o
clang -std=gnu99 -O1 -fno-strict-aliasing -fwrapv -Iinclude \
  -include crisp/search.h app.c search.o -o app
./app
```

On EM, compile `c/core/search.c` for the same ACK target as the application
and pass the compact object with `--link`, as in the
[CP/M example](cowgol.md#build-an-application).

The wrapper accepts a `uint16` element count. The EM22 C provider rejects
counts above 32767 because an array of that many two-byte elements cannot
fit in the 16-bit address space. Available memory and compiler object-size
limits also constrain actual arrays. Cgen uses a native C `cl_size` for the
position out parameter. EM22 and EM44 use their model's own word width.
Each wrapper returns the checked, bounded position as a Cowgol `uint16`.
The search uses the original array without allocating or copying its elements.

## Array alignment on Cgen

Cowgol's Cgen frontend assigns two-byte alignment to `int16`. An array
inherits its element alignment, including when it occurs inside a record.
The frontend rounds each variable and record field offset up to its type's
alignment. The linker places procedure workspaces on eight-byte boundaries
in a `uint64_t` array. These rules allow a native Cowgol `int16` array
to be read directly by C on both tested Cgen targets.
[Frontend layout](https://github.com/CrispStrobe/cowgol/blob/b84c89c26694bdb34fba1f37517949404ff2f1ff/src/cowfe/archcgen.coh#L17-L59)
· [Array types](https://github.com/CrispStrobe/cowgol/blob/b84c89c26694bdb34fba1f37517949404ff2f1ff/src/cowfe/symbols.coh#L53-L64)
· [Workspace assignment](https://github.com/CrispStrobe/cowgol/blob/b84c89c26694bdb34fba1f37517949404ff2f1ff/src/cowlink/graph.coh#L82-L95)

In the released SDK's output for the standalone fixture, a three-byte
local starts at workspace byte 544. The following `int16[3]` starts at
548. Within the second element of a record array, a one-byte marker at
564 precedes an `int16[3]` at 566. The fixture searches both arrays and
checks the neighboring bytes. Native CI enables Clang's alignment
sanitizer on the generated Cowgol application and on the separately
compiled C provider.

```sh
python3 tools/test-search-cowgol.py cgen --cowgol "$COWGOL_SDK" --sanitize-alignment
```

## Replay

Run `tools/test-search-cowgol.py` with the same paths and route names used
by the [Cowgol replay](cowgol.md#replay). The harness translates every row of
[the shared search vectors](../tests/vectors/search.tsv) into typed Cowgol
arrays and calls, then compiles them with the fixture. It also exercises signed extrema,
a duplicate, misses at the start, between elements and at the end, empty
input, a null pointer with nonzero count, a slice, and insertion positions
257 and 260. The EM22 cohort also exercises refusal of a count that would
overflow its address space. Each route checks that omitting the C provider
produces a linker diagnostic naming `cl_i16_lower_bound`.
