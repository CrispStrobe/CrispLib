# Signed 16-bit lower bound

For a sequence in nondecreasing order, `cl_i16_lower_bound` returns the first
index where the key could be inserted while preserving the order. It also
returns whether the key occurs. For `[-9, -2, -2, 7]`, searching for `-2`
returns `(1, 1)`. Searching for `3` returns `(3, 0)`, and searching for
`8` returns `(4, 0)`. An empty sequence returns `(0, 0)`.

```c
#include <crisp/search.h>

int main(void)
{
    const cl_i16 values[] = {-9, -2, -2, 7};
    cl_size position;
    cl_u8 found;
    cl_status status = cl_i16_lower_bound(values, 4, -2, &position, &found);
    return status == CL_OK && position == 1 && found == 1 ? 0 : 1;
}
```

```sh
clang -std=c89 -pedantic-errors -Iinclude app.c c/core/search.c -o app
./app
```

## C contract

- Elements and keys have exactly 16 signed bits and span −32,768 to 32,767.
  The position and the element count use the target's `cl_size`. Positions
  above 65,535 are representable on hosts with a sufficiently large size type.
- The caller supplies a live, correctly aligned array with at least
  `length` elements and two distinct writable outputs. Sorting and array
  extent are caller preconditions. The core compares elements directly and
  performs logarithmically many probes with constant local storage.
- A null array with zero length succeeds. A missing output, a null array
  with a nonzero length or a count whose byte extent cannot fit in
  `cl_size` returns `CL_INVALID_ARGUMENT`. Supplied outputs retain their
  previous values on failure.
- The search narrows the half-open range `[lo, hi)`. Frontends that own
  their own indexed data can ask `cl_search_midpoint(lo, hi)` for the next
  index, read their element and call `cl_i16_search_step(&lo, &hi, sample, key)`.
  The midpoint precondition is `lo <= hi`. For a step, the two pointers must
  address separate bounds and `lo < hi`. Invalid steps leave them untouched.
  Once the bounds meet, the insertion position is `lo`. A final equality
  test at that position, when it lies inside the array, distinguishes a hit.

## Choosing a frontend

| Frontend | Representation and entry point |
| --- | --- |
| C | Contiguous `cl_i16` array and native-size output position. |
| ACK Pascal | Fixed 16-element Pascal integer buffer, checked length and C bridge, or standalone Pascal routines with the same signature. |
| ACK Modula-2 | Import `CrispSearch` and pass its fixed buffer type. The bridge checks elements before conversion. |
| ACK BASIC | Fixed-capacity integer array and a BASIC subroutine with checked C search steps. |
| Cowgol | `ClI16LowerBound` takes an element pointer and a `uint16` count and returns status, position and found. |
| CrispBASIC | A BASIC array interface runs across the rich compiler, compact compiler and interpreters. See its guide for capacity and provider selection. |
| CrispLogo | An indexed Logo reader can represent the whole signed domain using a signed high byte and an unsigned low byte. The rich language also has a list adapter. |
| Brickwright JavaScript | `crispLib.lowerBoundI16(values, key)` accepts an Array or Int16Array and returns `{position, found}`. |
| Brickwright Python | `from crisplib import lower_bound_i16` accepts a list or tuple and returns `(position, found)`. |

[ACK examples and measured images](ack-search.md) · [Cowgol source and replay](search-cowgol.md) · [BASIC and Logo examples](search-basic-logo.md) · [Worker SDK](brickwright.md)

## Browser memory and cost

Both Brickwright languages call the contiguous C function. Each search
validates and copies up to 32,767 elements into the Wasm module as
little-endian signed 16-bit values. The copy takes linear time, followed
by the logarithmic search. This adapter favors a single checked call on
classroom-sized collections. It allocates a snapshot before writing Wasm
memory so that a nested call from a JavaScript array getter cannot
overwrite the outer call's input. Each worker owns its instance.

The search Wasm module is loaded on the first search. With the pinned
Clang it is 394 bytes and has zero imports. Its linear memory budget is
two Wasm pages (128 KiB), allocated as needed. The CRC Wasm payload in
the same SDK remains 274 bytes. The 7,705-byte generated ES module
includes both payloads, both language adapters and the license.

## Replaying the C checks

```sh
python3 tools/test-search-core.py
```

The host suite compares results with Python's `bisect_left` for all 65,536
possible keys against a deterministic sorted array, exhaustive small arrays
over an endpoint-heavy alphabet, the shared reference vectors, and a case
with an insertion position beyond 65,535. The C fixture also checks pointer
errors, result preservation and midpoint arithmetic near the maximum
target-size value. The [shared vectors](../tests/vectors/search.tsv)
cover signed extrema, duplicates, empty input and insertions on both sides.
