# Bounded Base64 decoding

`crisp.base64` decodes canonical, padded standard Base64 into binary bytes. For example, `AP+A` produces the three bytes `00 FF 80`, and `MTIzNDU2Nzg5` produces the nine ASCII digits whose CRC-16/CCITT-FALSE is `29B1`. Use the returned count when passing decoded data to another module. The output can contain zero anywhere.

## C contract

```c
#include <crisp/base64.h>

cl_u8 data[] = "AP8=";
cl_size written;
cl_status status = cl_base64_decode(data, 4, data, 2, &written);
/* On success written is 2, and the first two bytes are 0 and 255. */
```

Build with `-Iinclude` and link `c/core/base64.c`. Supply the exact number of encoded bytes and the number of writable destination bytes. The provider reads and writes no terminator. It needs constant workspace and performs no allocation.

| Status | Condition | Effect on destination |
| --- | --- | --- |
| `CL_OK` (0) | Canonical input fits, including empty input | Writes exactly the returned count and preserves the tail |
| `CL_INVALID_ARGUMENT` (1) | Invalid pointer/count combination, malformed input or partial overlap of active ranges | Preserves the entire destination |
| `CL_INSUFFICIENT_CAPACITY` (2) | Valid input needs more bytes | Preserves the entire destination |

The input length must be a multiple of four. A final group can use one or two `=` characters. Unused low bits in its last significant character must be zero. For example, `Zg==` yields `f`, and `Zh==` is invalid. Whitespace, URL-safe characters, omitted tail padding and additional padding all fail. Complete unpadded four-character groups are valid.

Use a separate writable `cl_size` object for `written`. Failures set it to zero when supplied. A null source is valid at zero length and a null destination is valid at zero capacity. Once the required pointers are checked, malformed text takes precedence over capacity, and capacity takes precedence over partial overlap. Exact in-place decoding, adjacent active ranges and disjoint active ranges are supported. Only the decoded prefix counts when testing destination overlap.

## Language entry points

| Consumer | Entry point | Bounds and storage |
| --- | --- | --- |
| C | `cl_base64_decode(src, n, dst, cap, &written)` | Caller-owned buffers and target-sized counts |
| Classical and C-backed ACK Pascal | `clb64decode(src, n, dst, cap, written, status)` | Fixed 16-character blocks, up to 12 decoded bytes |
| ACK Modula-2 | `CrispBase64.clb64decode(src, n, dst, cap, written, status)` | Fixed 16-byte blocks |
| ACK BASIC | `CALL clbb64(A%(0),N%,B%(0),C%,W%,S%)` | Up to 16 elements per block, each source value checked as an octet |
| Cowgol | `(status, written) := ClBase64Decode(&src[0], n, &dst[0], cap);` | Caller-owned byte arrays, unsigned 16-bit lengths |
| CrispBASIC | `FNclb64put(index,byte)`, then `FNclb64read(capacity,field)` | Up to 124 encoded bytes, 93 decoded bytes |
| CrispLogo | `clb64put index byte`, then `clb64read capacity field` | Same staging and limits as CrispBASIC |
| Brickwright JavaScript | `crispLib.base64DecodeInto(text, output)` | String into a supplied `Uint8Array`. Returns the byte count. |
| Brickwright Python | `from crisplib import base64_decode_into`, then `base64_decode_into(text, output)` | String into an existing list. Returns the byte count. |

BASIC and Logo stage a request sequentially starting at index zero. Use `put(-1,0)` to start an empty request. Read field −1 for the count or fields 0 through count−1 for byte values. A short capacity returns −2 and permits a retry. Each Brickwright console accepts up to 65,532 encoded characters, producing at most 49,149 bytes. The C API is reentrant. The staged frontends keep one current request per runtime.

[ACK and Cowgol examples and measurements](base64-ack-cowgol.md) · [BASIC and Logo build and call examples](base64-basic-logo.md) · [Brickwright worker API](brickwright.md)

## Verification

The 31 shared vectors contain fixed binary results, short destinations, malformed late input, invalid padding, NUL and high source bytes. The host replay checks the fixtures against Python's strict decoder plus a canonical re-encode. It also tests every possible one- and two-byte payload, all input octets in each position and 429 placements of overlapping, adjacent and disjoint buffers. Native Pascal supplies a separate implementation for the fixed-block profile. The C provider and Pascal routine are original MIT-licensed code.

[Shared vectors](../tests/vectors/base64.tsv) · [Host replay](../tools/test-base64-core.py) · [Qualification report](../reports/2026-12-05/base64.md)
