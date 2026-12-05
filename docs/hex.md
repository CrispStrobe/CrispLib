# Hexadecimal byte decoding

The text `00aFff` decodes to three bytes, 0, 175 and 255. Each pair of ASCII digits contributes one output byte, most significant nibble first. The API accepts upper and lower case. Empty input succeeds with zero bytes written. A prefix, separator, whitespace, embedded NUL in the input or any other non-hexadecimal character is an error. Decoded output can contain every byte value, including zero.

## C interface

```c
#include <crisp/hex.h>

cl_status cl_hex_decode(const cl_u8 *src, cl_size length,
                        cl_u8 *dst, cl_size capacity, cl_size *written);
```

Pass the number of input bytes and the number of writable output bytes. The function never reads or writes a terminator. It validates the complete input before committing any output. On success, the destination prefix contains the decoded bytes and its tail retains the original values.

| Result | Meaning | Written count |
| --- | --- | --- |
| `CL_OK` (0) | Every pair decoded | `length / 2` |
| `CL_INVALID_ARGUMENT` (1) | Required pointer missing, odd length, invalid digit, or unsupported overlap | 0 when a written-count pointer was supplied |
| `CL_INSUFFICIENT_CAPACITY` (2) | Well-formed input needs more space | 0 |

Use a separate writable `cl_size` for the count. A null source is permitted at length zero and a null destination at capacity zero. Malformed text takes precedence over insufficient capacity. After validating syntax and capacity, the routine accepts identical input/output starts and disjoint active ranges. Any other intersection between the input and the decoded prefix is rejected. Adjacent ranges and unused destination capacity can safely share a larger allocation. Both failure statuses preserve the entire destination.

```c
cl_u8 data[] = {0x30, 0x30, 0x61, 0x46, 0x66, 0x66};
cl_size written;
cl_status status = cl_hex_decode(data, sizeof(data), data, sizeof(data), &written);
/* status == CL_OK, written == 3, data starts with 0x00, 0xaf, 0xff. */
```

Link `c/core/hex.c` and add `include` to the header search path. The decoder uses constant workspace, zero heap and linear time. The two scalar helpers accept integer ASCII codes. `cl_hex_digit(code)` returns 0 through 15, and `cl_hex_pair(high, low)` returns 0 through 255. Both return −1 for an invalid argument. The BASIC and Logo bindings use these helpers when the language owns the storage.

## Calls and limits by consumer

| Consumer | Call | Storage and result |
| --- | --- | --- |
| C | `cl_hex_decode(src, n, dst, cap, &written)` | Byte buffers, target-sized lengths, status result |
| Standalone or C-backed ACK Pascal | `clhexdecode(src, n, dst, cap, written, status)` | Generated 16-character packed blocks. A source block can yield up to eight bytes. |
| ACK Modula-2 | `CrispHex.clhexdecode(src, n, dst, cap, written, status)` | Source and destination are 16-element `CrispHex.Block` values passed by reference. |
| ACK BASIC | `CALL clbhex(A%(0),N%,B%(0),C%,W%,S%)` | Integer arrays and explicit accessible ranges of up to 16 elements per block. Input elements are range-checked before conversion. |
| Cowgol | `(status, written) := ClHexDecode(&src[0], n, &dst[0], cap);` | Caller-owned byte ranges with unsigned 16-bit lengths |
| CrispBASIC | Set `clhexsrc%()`, `clhexdst%()`, `clhexlen%` and `clhexcap%`, then `GOSUB 60000`. | Integer arrays, zero-based byte positions. Read `clstatus%` and `clwritten%`. |
| CrispLogo | Define `clhexread` and `clhexwrite`, then call `clhexdecode length capacity`. | The reader supplies integer character codes by index. The writer receives an index and decoded byte. Read `clstatus` and `clwritten`. The reader must be stable across both passes and the writer must support the declared capacity. |
| Brickwright JavaScript | `const n = crispLib.hexDecodeInto(text, out)` | String to a supplied `Uint8Array`. Returns a count or throws. |
| Brickwright Python | `n = crisplib.hex_decode_into(text, out)` | String to a supplied mutable list. Returns a count or raises an exception. |

The browser worker bindings accept at most 65,534 input characters and can decode up to 32,767 bytes per call. Their freestanding Wasm provider starts with one 64 KiB memory page and can grow to two. CrispBASIC and CrispLogo accept lengths and capacities through 32,767. Their [frontend guide](hex-basic-logo.md) describes the compiler flags and the routines to include. A caller working with those frontends can start with the runnable [BASIC fixture](../tests/hex-basic/decode.bas) or [Logo fixture](../tests/hex-logo/decode.lgo). The [ACK and Cowgol guide](hex-ack-cowgol.md) includes a complete Pascal program. The [worker guide](brickwright.md) covers installation and error mapping.

## Verification

The [shared vectors](../tests/vectors/hex.tsv) encode the raw input and expected output as hex columns so that NUL, newline and non-ASCII bytes survive transport. The [host test](../tools/test-hex-core.py) compares every possible pair of input octets with Python's `binascii.unhexlify`, checks overlapping buffer placements and runs a C application using all five modules. The [qualification report](../reports/2026-12-05/hex.md) identifies the target runs, source pins, archive size deltas and full catalog record.
