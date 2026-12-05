# Canonical Base64 encoding

`crisp.base64_encode` converts binary octets to standard padded ASCII Base64. The three input bytes `00 FF 80` encode to `AP+A`. Removing the last byte gives `AP8=`. The encoder and [decoder](base64.md) live in separate translation units, so an application can link either direction independently.

## C API

```c
#include <crisp/base64_encode.h>

/* Eight writable bytes. Encode the first four in place. */
cl_u8 data[8] = {0, 255, 128, 102};
cl_size written;
cl_status status = cl_base64_encode(data, 4, data, sizeof(data), &written);
/* CL_OK, written == 8, data now contains the eight bytes of "AP+AZg==". */
```

Compile `c/core/base64_encode.c` and add `include` to the include path. Pass a separate writable `cl_size` object for `written`. All lengths and capacities are byte counts. The function writes exactly four ASCII bytes for each group of up to three source bytes, including the required final padding. Output has no line breaks or trailing NUL. A full group needs no padding.

| Call outcome, in precedence order | Status | Result |
| --- | --- | --- |
| Missing count pointer, nonempty source with a null pointer, or positive capacity with a null destination | `CL_INVALID_ARGUMENT` (1) | Preserves destination and zeros the count when supplied |
| Empty input with valid pointer/count combinations | `CL_OK` (0) | Returns zero and preserves destination |
| Output exceeds capacity or the largest representable `cl_size` | `CL_INSUFFICIENT_CAPACITY` (2) | Preserves destination and zeros count |
| Different start addresses whose active ranges overlap | `CL_INVALID_ARGUMENT` (1) | Preserves destination and zeros count |
| Disjoint active ranges or identical start addresses, sufficient capacity | `CL_OK` (0) | Returns the encoded length and preserves the suffix |

For different start addresses, the active destination range ends after the last encoded byte. The unused suffix of a larger buffer may overlap the source. For identical starts, the implementation reads each three-byte group before expanding it and traverses the buffer backwards. It allocates no heap memory. Empty input permits two null buffer pointers and zero capacity.

The provider checks whether the required group count fits in `capacity / 4` before multiplying. With a 16-bit `cl_size`, 49,149 input bytes produce 65,532 output bytes. The next input length requires 65,536 bytes. Address space, application storage and individual bindings can impose smaller limits.

## Language entry points

| Consumer | Entry point | Caller-visible limit or result |
| --- | --- | --- |
| C | `cl_base64_encode(src, n, dst, cap, &written)` | Target-sized counts and caller-owned storage |
| Pascal | `clb64encode(src, n, dst, cap, written, status)` | Independent classical Pascal or C-backed routine, 16-byte output block |
| Modula-2 | `CrispB64Enc.clb64encode(src, n, dst, cap, written, status)` | 16-byte output block |
| ACK BASIC | `CALL clbben(A%(0),N%,B%(0),C%,W%,S%)` | 16-element blocks, source integers checked as octets |
| Cowgol | `(status, written) := ClBase64Encode(&src[0], n, &dst[0], cap);` | Caller-owned buffers and unsigned 16-bit counts |
| CrispBASIC | `FNclb64eput(index,byte)`, then `FNclb64eread(capacity,field)` | Stages up to 93 source bytes, returns up to 124 ASCII bytes |
| CrispLogo | `clb64eput index byte`, then `clb64eread capacity field` | Same limits as CrispBASIC |
| Brickwright JavaScript | `crispLib.base64Encode(Uint8Array.of(0, 255))` | Returns the string `AP8=`. The input remains available. |
| Brickwright Python | `from crisplib import base64_encode`, then `base64_encode([0, 255])` | Returns `"AP8="`. Accepts bytes, a list or a tuple. |

The 16-byte ACK block holds the encoding of up to 12 input bytes. The two Brickwright workers accept up to 49,149 input bytes. The staged BASIC and Logo interfaces use field −1 to read the length and fields starting at zero to read the ASCII output. A short capacity returns −2, and a retry can use the staged input. Start a new nonempty request at index zero. Pass `(-1, 0)` to start an empty request.

[ACK and Cowgol guide](base64_encode-ack-cowgol.md) · [BASIC fixture](../tests/base64_encode-basic/encode.bas) · [Logo fixture](../tests/base64_encode-logo/encode.lgo) · [Brickwright worker API](brickwright.md) · [Qualification report and target costs](../reports/2026-12-05/base64_encode.md)
