# Base64 encoding in CrispBASIC and CrispLogo

The encoder accepts up to 93 binary octets per request and returns up to 124 ASCII bytes. It expands the input in place in its own 124-byte staging buffer. The decoder has independent storage, so a program can feed it encoded characters as they become available.

| Operation | CrispBASIC | CrispLogo |
| --- | --- | --- |
| Stage a byte at a consecutive index from zero | `FNclb64eput(index,byte)` | `clb64eput index byte` |
| Start an empty request | `FNclb64eput(-1,0)` | `clb64eput (0 - 1) 0` |
| Read the encoded length | `FNclb64eread(capacity,-1)` | `clb64eread capacity (0 - 1)` |
| Read one encoded byte | `FNclb64eread(capacity,index)` | `clb64eread capacity index` |

A write at index zero starts a new request. A successful write returns zero. The byte must be an integer from 0 to 255. A read accepts capacities from 0 to 124 and fields from −1 to 123. Its first success finalizes the encoding. Further reads use the cached result. For input bytes 0, 255 and 128, the output bytes are 65, 80, 43 and 65, the ASCII characters in `AP+A`. The two [BASIC](../tests/base64_encode-basic/encode.bas) and [Logo](../tests/base64_encode-logo/encode.lgo) examples include an empty request and retry with the exact capacity.

| Result | Meaning |
| --- | --- |
| −1 | The supplied byte is outside the accepted integral range. Restart the request. |
| −2 | The capacity is too small. Retry with a larger capacity. |
| −3 | The field index is within the supported range but beyond the encoded length. |
| −4 | The index is discontinuous, a write follows finalization, a field or capacity is outside its permitted range, or a previous write invalidated the request. Index zero or the empty-request call restarts staging. |

## Build and replay

- **CrispBASIC** uses `--emit-c --allow-crisplib-base64-encode` for rich C99 and compact C89 output. For native BBCSDL append the [numbered functions](../bindings/basic/base64_encode-interpreter.bas) and load the [SYS shim](../bindings/basic/base64_encode-interpreter.c) linked with the C provider. Set `CRISPLIB_BASE64_ENCODE_ROOT` when building the browser interpreter. [CrispBASIC #104](https://github.com/CrispStrobe/crispbasic/pull/104)
- **CrispLogo** uses `-DCRISPLIB_BASE64_ENCODE_ROOT=/path/to/CrispLib` for the host interpreter and compiler. Its browser builder accepts `--with-crisplib-base64-encode` with the reviewed sources under `core/crisplib`. [CrispLogo #47](https://github.com/CrispStrobe/CrispLogo/pull/47)
- **Generated applications** link `c/core/base64_encode.c` and include the CrispLib root and its `include` directory. The encoder can be built on its own. Programs using the decoder also link `c/core/base64.c` and select its separate frontend option.
- **Qualification** runs the [shared vectors](../tests/vectors/base64_encode.tsv), the staging limits and the missing-provider link control. The ten-module [BASIC](../tests/base64_encode-basic/combined.bas) and [Logo](../tests/base64_encode-logo/combined.lgo) applications stage the byte 65, feed the four encoded bytes to the decoder, then use the decoded byte in a hex operation that returns 175. [Replay](../tools/test-base64_encode-basic-logo.py)
