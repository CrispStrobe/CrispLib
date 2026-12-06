# Lowercase hexadecimal encoding

`crisp.hex_encode` emits two ASCII digits per byte, most significant nibble first. The bytes `00 80 FF` produce the six characters `0080ff`. The caller chooses storage, and the output ends after the last digit. The [decoder](hex.md) accepts the emitted text. Each direction has its own linkable provider.

## C API

```c
#include <crisp/hex_encode.h>

int main(void)
{
    cl_u8 data[7] = {0, 128, 255, 0, 0, 0, 42};
    cl_size written;
    cl_status status = cl_hex_encode(data, 3, data, 6, &written);
    /* On success, written is 6, data[0..5] holds "0080ff",
       and the caller's guard byte data[6] is still 42. */
    return status;
}
```

Compile `c/core/hex_encode.c` with `include` on the include path. Use a separate writable `cl_size` object for the count. Source length and destination capacity are in bytes. The encoder appends neither a terminator nor a separator. Identical starts support in-place expansion. With different starts the active input and output ranges must be disjoint. The source may overlap an unused destination suffix. The C provider uses constant auxiliary storage and reads in reverse order.

| First applicable condition | Return value | Effect |
| --- | --- | --- |
| Missing count pointer, null source with positive length, or null destination with positive capacity | `CL_INVALID_ARGUMENT` (1) | Preserves the destination and zeros the count when supplied |
| Valid empty input | `CL_OK` (0) | Writes zero bytes. Both data pointers may be null with zero capacity. |
| `length > capacity / 2` | `CL_INSUFFICIENT_CAPACITY` (2) | Zeros the count and preserves the destination, including when twice the length cannot be represented |
| Partial overlap of the active ranges | `CL_INVALID_ARGUMENT` (1) | Zeros the count and preserves the destination |
| Valid buffers with enough room | `CL_OK` (0) | Writes exactly twice the source length and preserves the suffix |

## Public calls

| Consumer | Entry point | Buffer or return value |
| --- | --- | --- |
| C | `cl_hex_encode(src, length, dst, capacity, &written)` | Caller-owned bytes and target-sized lengths |
| Pascal | `clhexencode(src, length, dst, capacity, written, status)` | Standalone classical Pascal or linked C, with 16-byte packed blocks |
| Modula-2 | `CrispHexEnc.clhexencode(src, length, dst, capacity, written, status)` | 16-byte blocks |
| ACK BASIC | `CALL clbhen(A%(0),N%,B%(0),C%,W%,S%)` | 16-element integer arrays, with each active input checked as an octet |
| Cowgol | `(status, written) := ClHexEncode(&src[0], n, &dst[0], cap);` | Caller-owned buffers and 16-bit counts |
| CrispBASIC | `FNclhexeput(index,byte)` and `FNclhexeread(capacity,field)` | Up to 63 bytes of input, 126 ASCII bytes of output |
| CrispLogo | `clhexeput index byte` and `clhexeread capacity field` | Same staged request as CrispBASIC |
| Brickwright JavaScript | `crispLib.hexEncode(Uint8Array.of(0, 128, 255))` | Returns the string `0080ff` |
| Brickwright Python | `from crisplib import hex_encode`, then `hex_encode([0, 128, 255])` | Returns `"0080ff"`. Accepts bytes, a tuple or a list of octets. |

In BASIC and Logo, start at index zero and append sequentially. Use `put(-1,0)` to start an empty request. A read with field −1 returns the output length. Fields from zero return ASCII values, so encoding byte 175 gives 97 then 102. A capacity failure (−2) permits a retry with the staged bytes. A read past the actual output returns −3. An invalid octet returns −1. Invalid staging order or arguments outside the index, capacity or field domain return −4. Restart an invalidated request at index zero.

The fixed 16-byte ACK output holds eight input bytes. A 16-bit unsigned count can describe at most 32,767 input bytes with 65,534 output bytes. Actual guest storage can impose a smaller limit. Each Brickwright worker accepts 32,767 input bytes and preserves the caller's input. [Execution results and target measurements](../reports/2026-12-05/hex_encode.md)
