# Signed 16-bit lower bound in ACK languages

Search the first `length` elements of an array sorted in nondecreasing order. The returned zero-based position is the first index whose value is at least the key. Equal values therefore produce the index of the first duplicate. An absent key returns the place where it could be inserted, which can equal the array length. `found` is 1 for an exact match and 0 otherwise.

The ACK bindings expose a block of 16 elements and accept a logical length of 0 through 16. Keys and active elements must be signed integers from −32768 through 32767. All four language routes return status 1 on an invalid length or value and preserve the previous position and found flag. Pass distinct variables for position, found and status. The caller supplies sorted input. Range validation is linear in the active length and the binary search performs a logarithmic number of probes.

## Pascal and Modula-2

Both languages use `clsearch(values, length, key, position, found, status)`. The Pascal type is `clsearchdata` and the Modula-2 type is `CrispSearch.Values`. Both arrays start at 0. A complete C-backed Pascal caller can use the following source.

```pascal
#
program example(output);
#include "search-type.p.inc"
var values: clsearchdata; position, found, status: integer;
#include "search-external.p.inc"
begin
  values[0] := -5; values[1] := -2; values[2] := -2;
  clsearch(values, 3, -2, position, found, status);
  writeln(position:1, ' ', found:1, ' ', status:1)
end.
```

With `SDK` set to the absolute CrispLib checkout and `ACKDIR` to the ACK installation, the following produces an EM22 application. It prints `1 1 0`.

```sh
"$ACKDIR/bin/ack" -mem22 -.p -I"$SDK/include" -I"$SDK/pascal/core" \
  -I"$SDK/bindings/ack" -o example.out example.p \
  "$SDK/bindings/ack/search_adapter.c" "$SDK/c/core/search.c"
"$ACKDIR/lib/ack/em_int" example.out
```

For **standalone Pascal**, include `search.p.inc` in place of `search-external.p.inc` and compile the Pascal source with `-I"$SDK/pascal/core"`. Its independent implementation searches the caller's array directly. It requires neither a C provider nor a modern Pascal runtime. [Pascal core](../pascal/core/search.p.inc)

For **Modula-2**, import `Values` and `clsearch` from `CrispSearch`, provide both `CrispSearch.def` and [CrispTypes.def](../bindings/ack/CrispTypes.def) to ACK and link with `-.mod`. The shared Pascal/Modula-2 adapter checks the caller's native-width integers and converts the active prefix to a local 32-byte array of exact-width C elements. This matters on EM44, where each language INTEGER occupies four bytes. [Definition module](../bindings/ack/CrispSearch.def) · [C adapter](../bindings/ack/search_adapter.c)

## ACK BASIC

Keep the default array base of 0, declare `DIM CLV%(15)`, set `CLN%` and `CLK%` to the logical length and key, then use `GOSUB 8000`. Read `CLP%`, `CLF%` and `CLS%` for the position, found flag and status. Reserve the subroutine's lines 8000–8190 and its `CLJ%`, `CLL%`, `CLH%` and `CLM%` scratch variables. Append the supplied numbered subroutine after the main program's `END`. Link `bindings/ack/search_basic.c` and `c/core/search.c` with the BASIC caller and select `-.bas`. [BASIC subroutine](../bindings/ack/lower_bound.bas)

BASIC indexes its own array and passes each sample to C by reference. The C provider calculates the midpoint and narrows the half-open interval at each probe. This keeps the guest array's base address and runtime descriptor inside BASIC. Unlike the Pascal/M2 adapter, the BASIC adapter needs no second copy of the input array.

## Executed tests

```sh
python3 tools/test-search-ack.py --ack "$ACKDIR"
python3 tools/test-search-ack.py --ack "$ACKDIR" \
  --target linux386 --qemu-i386 /usr/bin/qemu-i386 \
  --target cpm --cpm-runner "$ACK_CPM_EMU" \
  --target msdos86 --brickwright-gui "$CRISP_BRICK_GUI" \
  --target em22-wasm --target em44-wasm --em-package "$CRISP_EM_PACKAGE"
```

On 2026-12-05 each of the four callers ran all twelve shared vectors, including the signed endpoints, first duplicate, empty array and insertion at the end. Additional cases exercise negative and excessive lengths, a full block, preserved output and Pascal guard words. The 32-bit models also exercise out-of-range keys and active elements. Three EM22 negative links require diagnostics naming the missing C search routine. [Vectors](../tests/vectors/search.tsv) · [Replay](../tools/test-search-ack.py)

The table gives **whole test images in bytes**, including startup, the language runtime, vector data and the tests. The two EM formats ran both under the native full interpreter and the Wasm-hosted full interpreter in Node. Linux i386 ran through QEMU, CP/M ran on ACK's 8080 emulator and DOS ran on Brickwright's 8086 bench. Together those represent 28 successful application executions. [Toolchain and runner pins](ack-crc16.md#reproduction)

| Caller | EM44 | EM22 | Linux i386 | CP/M-80 | DOS86 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Pascal with standalone provider | 4,459 | 3,983 | 8,369 | 9,495 | 6,462 |
| Pascal with C provider | 4,423 | 3,791 | 8,008 | 8,389 | 5,844 |
| Modula-2 with C provider | 12,377 | 11,655 | 29,368 | 29,373 | 20,534 |
| ACK BASIC with C search primitives | 27,774 | 25,396 | 44,821 | 43,588 | 31,102 |
