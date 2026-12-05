# Signed 16-bit range sorting

Use this module to sort part of a sequence and keep its surrounding elements in their original slots. For example, sorting indices 1 through 4 of `[90, 4, -2, 4, 1, -90]` gives `[90, -2, 1, 4, 4, -90]`. Pass `first = 1` and **exclusive** `limit = 5`. A sorted range may then be passed to the [lower-bound search](search.md).

## C89 API

```c
#include <crisp/sort.h>

int main(void)
{
    cl_i16 values[] = {90, 4, -2, 4, 1, -90};
    return cl_sort_i16(values, 6, 1, 5);
}
```

Pass a writable, aligned array of `count` elements and indices satisfying `0 <= first <= limit <= count <= 32767`. The elements are signed integers from −32,768 through 32,767. Pass `NULL` only for a zero count. The function returns `CL_OK` on success. Empty ranges and singleton ranges succeed without writes. An invalid count, range, or null pointer with a nonzero count returns `CL_INVALID_ARGUMENT` before any access to the buffer. The caller supplies its actual capacity, including when using an interior pointer. C cannot discover the allocation size from that pointer.

The contiguous C provider uses iterative heapsort. For a selected range of length *k* it takes O(*k* log *k*) worst-case time and O(1) auxiliary space, with no allocation, recursion or global state. Equal values may change relative order. The public ordering primitive `cl_sort_i16_after(left, right)` accepts two validated signed-16 values as C `int` and returns 1 for strictly greater, otherwise 0. Compare operands by sign first on ACK’s 8080 route. The shared signed-extrema vector caught an incorrect result from a direct signed comparison on that target.

Compile the [provider](../c/core/sort.c) and add `include/` to the compiler's header search path. The public sort header uses the `cl_i16` type from the ABI v1 search header. Only the sort object needs to be linked.

## Language interfaces

| Caller | Storage and behavior |
| --- | --- |
| C and Cowgol | Direct writable signed-16 buffer. Cowgol supplies the element pointer, available count, first and exclusive limit to `ClSortI16`. The EM22, EM44 and generated-C wrappers match their target’s calling convention. |
| ACK Pascal and Modula-2 | `clsort(values, count, first, limit, status)` uses a fixed block of 16 native integers. The C adapter validates and narrows the logical input into a 32-byte temporary, sorts, and copies back the selected range. |
| Standalone Pascal | Compose the type and procedure from `pascal/core/sort*.p.inc`. The same 16-element interface performs selection sort in Pascal with constant workspace. |
| ACK BASIC | `CALL clbsort(CLV%(0),CLN%,CLL%,CLH%,S%)` passes the first cell of a 16-element integer array and four integer variables. The adapter handles BASIC’s argument order. |
| CrispBASIC | The routine at line 62000 sorts a range of the integer array `cldata%()`. It validates the logical count and uses insertion sort in frontend-owned storage. Compilers and the native interpreter call the C ordering primitive. The restricted browser interpreter uses a BASIC comparison. |
| CrispLogo | `clsort` uses the caller's reader and writer. Each element is a signed high byte and an unsigned low byte, which keeps the full i16 range representable on compact Logo. `clsortlist` in rich Logo preserves the original list and places the result in `clsorted`. |
| Brickwright JavaScript and Python | `crispLib.sortI16(values, first, limit)` accepts a dense writable array or an Int16Array. `crisplib.sort_i16(values, first, limit)` accepts a Python list. Both validate, call C in Wasm and copy the selected range back. [Worker examples and memory budget](brickwright.md) |

See the [ACK and Cowgol examples and measured images](sort-ack-cowgol.md) and [BASIC and Logo examples and build instructions](sort-basic-logo.md).

The 32,767-element limit belongs to the C entry point. Each language adapter also enforces the limits of its own storage. The 16-element ACK blocks, array-backed BASIC storage, Logo readers, and Wasm worker copies have distinct budgets. The BASIC and Logo routines use O(*k*²) comparisons in the worst case. The rich Logo list writer constructs new lists. Its allocation and traversal costs depend on the list length.

## Host qualification and link cost

`python3 tools/test-sort-core.py` builds C89, C99 and C11 callers. The oracle checks all subranges of all arrays up to length six over three signed values, the 12 [shared vectors](../tests/vectors/sort.tsv), and maximum-capacity sorted, reverse-ordered and random data. The full array is compared after each call, including both sides of the selected range.

On Linux x86-64 using Clang 19.1.7 at `-Oz`, the baseline and sort-linked versions of the [same workload](../tests/size/sort.c) measured 1,212 and 1,655 bytes of `text` in GNU `size`, a 443-byte increase. Both measured 520 bytes of `data` and 8 bytes of `bss`. The freestanding provider object measured 376 bytes of text, zero data and BSS, and had no undefined symbols. The baseline executable contained no sort symbols. These are host measurements and include the caller change and linker effects.

```sh
clang -std=c89 -pedantic-errors -Oz -ffunction-sections -fdata-sections \
  -Iinclude -ffreestanding -fstack-usage -c c/core/sort.c -o sort.o
ar rcs libsort.a sort.o
for mode in baseline sort; do
  case "$mode" in sort) define=-DWITH_SORT ;; baseline) define= ;; esac
  clang -std=c89 -pedantic-errors -Oz -ffunction-sections -fdata-sections \
    -Iinclude -Wl,--gc-sections $define tests/size/sort.c libsort.a -o "$mode"
done
size baseline sort sort.o
nm -u sort.o
```

On this build, Clang reports per-function static stack usage of 40 bytes for `cl_sort_i16`, 72 bytes for `sift_down` and zero for the comparison. Target-specific application stack reservations and mixed-language adapters must be measured separately.
