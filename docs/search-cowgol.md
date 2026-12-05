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
`crisp/search.h` when compiling the generated application C, and link the
C provider object. On EM, compile the provider for the same ACK target as
the application and pass the compact object with `--link`. The [build
examples](cowgol.md#build-an-application) show both commands for CRC. For
search, substitute `tests/search-cowgol/lower-bound.cow`, `c/core/search.c`
and `crisp/search.h` respectively.

The wrapper accepts a `uint16` element count. The EM22 C provider rejects
counts above 32767 because an array of that many two-byte elements cannot
fit in the 16-bit address space. Available memory and compiler object-size
limits also constrain actual arrays. Cgen uses a native C `cl_size` for the
position out parameter. Its C build uses `-fno-strict-aliasing` for both the
generated workspace and the linked provider. EM22 and EM44 use their model's own word width.
Each wrapper returns the checked, bounded position as a Cowgol `uint16`.
The search uses the original array without allocating or copying its elements.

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
