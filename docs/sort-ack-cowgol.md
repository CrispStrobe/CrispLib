# Sorting a signed 16-bit range in Pascal, Modula-2, ACK BASIC and Cowgol

Each binding sorts the zero-based half-open range `[first, limit)` in the caller's array. Set `first` to 0 and `limit` to the element count to sort the entire array. Equal bounds select an empty range. Elements outside the range retain their original order and value. Status 0 means success and status 1 means invalid input. The adapter validates the call before writing the first element.

## Pascal, Modula-2 and ACK BASIC

The ACK adapters support a fixed block of 16 native-width integers. Pass the logical count of initialized elements, from 0 through 16, and keep the status variable separate from the array. Every element below the logical count must fit in signed 16 bits, including elements outside the selected range. This is checked on targets with wider integers. Unused slots at or beyond the logical count can be left uninitialized.

| Caller | Declaration and call |
| --- | --- |
| Pascal with C provider | Include `sort-type.p.inc`, declare `a: clsortdata`, then include `sort-external.p.inc`. Call `clsort(a, count, first, limit, status)`. |
| Standalone Pascal | Use the same type and call, and include `sort.p.inc` for the implementation. |
| Modula-2 | `FROM CrispSort IMPORT Values, clsort;` declares the array type and procedure. Call `clsort(a, count, first, limit, status)`. |
| ACK BASIC | With default base 0, declare `DIM A%(15)`. Set integer variables for the count and bounds. Use `CALL clbsort(A%(0),N%,L%,H%,S%)`. |

The C-backed routes link `bindings/ack/sort_adapter.c` and `c/core/sort.c`. Pascal and Modula-2 pass the array by reference and the count and bounds by value. BASIC passes references to its first element and four integer variables. The adapter accounts for BASIC's argument order, validates the whole active input, copies it into a 32-byte local block, invokes the C heapsort and writes back only the selected elements. No caller supplies an integer containing a memory address. Standalone Pascal directly sorts its native array using selection sort, with constant workspace and at most 120 signed comparisons for a full block. [C adapter](../bindings/ack/sort_adapter.c) · [Pascal implementation](../pascal/core/sort.p.inc)

For example, this program prints `90 -2 1 4` after sorting the final three elements.

```pascal
#
program example(output);
#include "sort-type.p.inc"
var a: clsortdata; status: integer;
#include "sort-external.p.inc"
begin
  a[0] := 90; a[1] := 4; a[2] := -2; a[3] := 1;
  clsort(a, 4, 1, 4, status);
  if status = 0 then writeln(a[0]:1, ' ', a[1]:1, ' ', a[2]:1, ' ', a[3]:1)
end.
```

With `SDK` set to the CrispLib checkout and `ACKDIR` to the ACK SDK, the following commands build and run the example.

```sh
"$ACKDIR/bin/ack" -mem22 -.p -I"$SDK/include" -I"$SDK/bindings/ack" \
  -I"$SDK/pascal/core" -o sort.out example.p "$SDK/bindings/ack/sort_adapter.c" "$SDK/c/core/sort.c"
"$ACKDIR/lib/ack/em_int" sort.out
```

## Combining Modula-2 and ACK BASIC modules

In Modula-2, import `CrispSort` and `CrispSearch` and qualify each procedure. Both exported `Values` names alias `CrispTypes.I16Block`, so the compiler accepts the same variable as a `VAR` argument for both procedures. The foreign definition modules and `CrispTypes.def` must be available to the frontend. Single-module callers can keep their existing imports. The shared definition also supplies `CrispCRC.Block` as a separate character-array type.

```modula2
VAR values: CrispSort.Values; status, position, found: INTEGER;
(* With six initialized values: *)
CrispSort.clsort(values, 6, 0, 6, status);
CrispSearch.clsearch(values, 6, 8, position, found, status);
```

The [Modula-2 program](../tests/ack-modules/all.mod) calls CRC, sorts a subrange, checks both neighboring elements, sorts the complete block and locates the first duplicate. The [ACK BASIC program](../tests/ack-modules/all.bas) performs the same operations on its `CLV%` array. BASIC supplies the first element by reference to `clbsort` and uses the numbered [search routine](../bindings/ack/lower_bound.bas). Both applications use the original caller-owned array throughout. At the three-module checkpoint they ran on all seven ACK routes. On CP/M-80 the three-module applications measured 29,675 bytes for Modula-2 and 23,833 bytes for BASIC. The current fixtures also use the scalar PRNG. [Four-module examples and replay](prng-ack-cowgol.md#execution-and-reproduction) Run `tools/test-ack-modules.py` with the same target and runner arguments as the standalone tests below.

## Combining Pascal modules

Include `crisplib-types.p.inc` once, before the program's variables. It declares both `clsortdata` and `clsearchdata` as names for the same Pascal array type, so an array passed by reference to sort can then be passed directly to search. It also declares the CRC block as a separate 1-based packed character array. Individual module type includes remain available to existing single-module programs.

After declaring the variables, include `crisplib-external.p.inc` to make the C-backed functions and procedures available. Link the C adapters and cores that the application calls. For a standalone program include the individual Pascal routine files instead. A program can also use a native Pascal sort alongside C-backed search and CRC by selecting the corresponding implementation or external include for each module. The [combined Pascal application](../tests/ack-pascal/modules.p) ran all three configurations on native EM22, EM44 and CP/M-80. Each application checks both CRC routines, all 49 ordered pairs from seven signed boundary values, and a search immediately after sorting the same array.

```sh
python3 tools/test-ack-pascal-modules.py --ack "$ACKDIR" --target em22 --target em44 \
  --target cpm --cpm-runner "$ACK_CPM_EMU"
```

## Cowgol

Cowgol supplies naturally aligned, mutable `int16` elements and calls the C provider directly. Only the pointer and three scalar arguments cross the boundary. The caller guarantees that a non-null pointer addresses at least `count` live entries. A null pointer is accepted for a zero count. The upper bound on count is 32,767 elements, subject to available memory. A pointer to an interior element can be passed with a shorter count and relative bounds. The EM22 and EM44 bindings use two- and four-byte C argument slots respectively. The Cgen binding also runs as an application Wasm build. [Cowgol build examples and toolchain pins](cowgol.md#replay)

```cowgol
include "cowgol.coh";
include "sort.coh";
var a: int16[] := {90, 4, -2, 1};
var status := ClSortI16(&a[0], @sizeof a, 1, 4);
if status != 0 then ExitWithError(); end if;
```

The [combined Cowgol program](../tests/sort-cowgol/combined.cow) sorts the middle of an array, searches that slice for the first duplicate and verifies CRC-16 over `123456789`. Its native Cgen build uses the installed Cowgol SDK and the three separately compiled providers.

```sh
python3 "$COWGOL_SDK/bin/cowgol" --emit c -I "$SDK/bindings/cowgol/cgen" \
  -o combined.c "$SDK/tests/sort-cowgol/combined.cow"
for module in crc16 search sort; do
  clang -std=c89 -pedantic-errors -O2 -fno-strict-aliasing -I"$SDK/include" \
    -c "$SDK/c/core/$module.c" -o "$module.o"
done
clang -std=gnu99 -O1 -fwrapv -fno-strict-aliasing -I"$SDK/include" \
  -include crisp/crc16.h -include crisp/sort.h combined.c crc16.o search.o sort.o -o combined
./combined
```

For direct EM, compile each provider to a model-specific `.k` file and pass each to the Cowgol build driver using a separate `--link` option. The combined program printed `combined OK` on all nine Cowgol routes.

## Executed coverage

Four ACK callers and nine Cowgol routes each ran the [12 shared vectors](../tests/vectors/sort.tsv). All four ACK callers also exercised invalid bounds, complete 16-element blocks and wide input refusal on the applicable models. Cowgol checked a null pointer with both zero and nonzero counts, oversize count refusal, arrays inside records with adjacent byte guards, an interior pointer, and mutations across index 255. Native Cgen used alignment traps. Each of the nine Cowgol routes and the three C-backed ACK callers on EM22 rejected a missing C provider.

The Pascal/C and Cowgol fixtures detected an ACK CP/M-80 comparison bug. On the pinned compiler, a plain C function returning `left > right` emits EM `cmi 2; tgt`. The 8080 rule lowers the two-byte comparison to subtraction. With the signed extrema `(-32768, 32767)` the wrapped difference gives true, and reversing the arguments gives false. The C helper handles differing signs before comparing same-sign values. This keeps the full signed range available on the affected SDK. [Pinned 8080 lowering](https://github.com/CrispStrobe/ack/blob/734ac2999c30323dda7d699130ee4fa4abbd3ff5/mach/i80/ncg/table#L1733)

The range tests also cover a negative exclusive limit of −32,768 with count and first both zero. On CP/M-80 a standalone Pascal implementation that checked only the relative order of the two bounds accepted this call. Each adapter now rejects negative counts and bounds individually. Both Pascal implementations passed a separate CP/M check over 1,000 triples from ten boundary values.

The tables show complete linked image sizes in bytes. The first table includes the language runtime, validation logic and vector application. EM22 and EM44 ran under both the native and Wasm-hosted full interpreter. Linux i386 ran under QEMU, CP/M-80 in an 8080 emulator and DOS86 in Brickwright's 8086 emulator. Cowgol additionally ran on native Cgen and as a Node-hosted Wasm application.

| Sort fixture | EM22 | EM44 | Linux i386 | CP/M-80 | DOS86 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Standalone Pascal | 4,197 | 4,699 | 9,693 | 9,757 | 7,298 |
| Pascal with C | 4,479 | 5,063 | 9,802 | 10,002 | 7,402 |
| Modula-2 with C | 12,725 | 13,413 | 31,393 | 31,330 | 22,288 |
| ACK BASIC with C | 22,721 | 24,781 | 38,950 | 29,047 | 28,264 |

The second table measures a direct C program that prints seven signed 16-bit values as hex. The enabled version calls `cl_sort_i16` on the middle five elements, which include both signed extrema. The runner compares the entire printed array to the independent expected output. Each target executed three images. The first omits the archive. The second supplies it on the link line with no call. The first two images are byte-identical on each target. The third calls the archived provider. The delta includes the call site and status check as well as the extracted code. EM archives compile their members with `-O -LIB` so ACK can extract them selectively.

| Direct C image | EM22 | EM44 | Linux i386 | CP/M-80 | DOS86 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Baseline | 1,933 | 2,279 | 4,214 | 5,692 | 3,210 |
| Unused archive | 1,933 | 2,279 | 4,214 | 5,692 | 3,210 |
| Sorted range | 2,253 | 2,659 | 4,705 | 6,242 | 3,578 |
| Added bytes | 320 | 380 | 491 | 550 | 368 |

Use the pinned runners and SDK from the [ACK guide](ack-crc16.md#reproduction). The ACK programs accept the same target and runner options as search. The Cowgol programs accept the routes and SDK arguments from the [Cowgol guide](search-cowgol.md#replay).

```sh
for script in tools/test-sort-ack.py tools/measure-sort-ack.py; do
  python3 "$script" --ack "$ACKDIR" --target em22 --target em44 \
    --target linux386 --qemu-i386 "$(command -v qemu-i386)" \
    --target cpm --cpm-runner "$ACK_CPM_EMU" \
    --target msdos86 --brickwright-gui "$CRISP_BRICK_GUI" \
    --target em22-wasm --target em44-wasm --em-package "$CRISP_EM_PACKAGE"
done
python3 tools/test-sort-cowgol.py cgen --sanitize-alignment --cowgol "$COWGOL_SDK"
```
