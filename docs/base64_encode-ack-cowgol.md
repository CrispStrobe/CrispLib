# Base64 encoding in ACK and Cowgol

The bytes 0 and 255 encode to the four ASCII bytes `AP8=`. The combined programs check those four characters, decode the actual encoded data, then calculate CRC-16/CCITT-FALSE over the two recovered octets. Their expected final checksum is `03FF`. [Pascal](../tests/ack-pascal/modules.p) · [Modula-2](../tests/ack-modules/all.mod) · [ACK BASIC](../tests/ack-modules/all.bas) · [Cowgol](../tests/base64_encode-cowgol/combined.cow)

| Language | Call | Buffer and count types |
| --- | --- | --- |
| ACK Pascal | `clb64encode(src, n, dst, cap, written, status)` | `clb64encdata` is a packed character array indexed from 1 to 16. Both counts are integers. Select the standalone Pascal implementation or the external procedure backed by C. |
| ACK Modula-2 | `CrispB64Enc.clb64encode(src, n, dst, cap, written, status)` | `CrispB64Enc.Block` is the shared `CrispTypes.ByteBlock` indexed from 0 to 15. |
| ACK BASIC | `CALL clbben(A%(0),N%,B%(0),C%,W%,S%)` | Supply accessible integer arrays and counts from 0 to 16. The adapter checks each input integer is in the range 0 through 255. |
| Cowgol | `(status, written) := ClBase64Encode(&src[0], n, &dst[0], cap);` | Include `base64_encode.coh` from the matching Cgen, EM22 or EM44 binding directory. Both byte counts and the result count are unsigned 16-bit integers. |

The fixed 16-byte ACK adapter can encode up to 12 octets in one call. An input of 13 octets requires 20 output bytes and returns status 2. Each binding preserves the destination and returns zero bytes written on failure. Identical source and destination addresses support expansion in place. Cowgol also passed a 258-byte input, producing 344 characters followed by an untouched guard byte. [Buffer contract](base64_encode.md)

## Standalone Pascal

```pascal
#
program encode(output);
#include "base64encode-type.p.inc"
var data: clb64encdata;
    i, count, status: integer;
#include "base64encode.p.inc"
begin
  data[1] := chr(0); data[2] := chr(255);
  clb64encode(data, 2, data, 4, count, status);
  if status = 0 then
    for i := 1 to count do write(data[i]);
  writeln
end.
```

With ACK installed in `ACKDIR`, compile the example as `encode.p` and run the resulting EM22 image. It prints `AP8=`.

```sh
"$ACKDIR/bin/ack" -mem22 -Ipascal/core -o encode.e encode.p
"$ACKDIR/lib/ack/em_int" encode.e
```

For the C-backed version, replace the implementation include with `base64encode-external.p.inc`, add `-Ibindings/ack -Iinclude`, and link `bindings/ack/base64encode_adapter.c` with `c/core/base64_encode.c`. The Modula-2 definition files are `CrispTypes.def` and `CrispB64Enc.def`. ACK BASIC calls the same adapter translation unit.

## Execution and resource measurements

The language fixtures exercise the 19 shared vectors, destination canaries and in-place expansion. Pascal additionally checks each possible single input octet against its independently indexed four-character expected result. ACK BASIC checks integer conversion, partial overlap in either direction and adjacent buffer ranges. Removing the encoder object fails the foreign ACK links on EM22 and CP/M-80. Every Cowgol route checks the missing symbol for the solo and composed program. A separate [EM22 limits fixture](../tests/base64_encode-ack/limits.c) supplies a 49,150-byte input object and a one-byte guarded destination. It verifies failure preservation both at 49,149 input octets (65,532 output bytes) and at 49,150 (65,536 output bytes, beyond 16-bit `cl_size`).

| Guest | Baseline image bytes | With unused archive | With encoder | Image growth | Direct application stack, baseline → called |
| --- | ---: | ---: | ---: | ---: | --- |
| EM22 | 1,613 | 1,613 | 2,115 | 502 | 55 → 103 bytes |
| EM44 | 1,887 | 1,887 | 2,399 | 512 | 99 → 191 bytes |
| Linux i386 | 3,934 | 3,934 | 4,626 | 692 | |
| CP/M-80 | 5,391 | 5,391 | 6,452 | 1,061 | 22 → 60 bytes |
| DOS86 | 2,954 | 2,954 | 3,538 | 584 | |

Baseline and unused-archive files were byte-identical on each measured guest. The size replay also creates an archive containing both the encoder and decoder objects. It runs each single-codec caller against its own archive and requires the same caller to remain byte-identical when linked against the two-member archive. On all five targets, neither single-codec program picked up the other provider. Native and Wasm-hosted EM22/EM44 executed the same guest fixtures. The direct C stack fixture exercises short capacity, partial overlap and successful in-place expansion with static input/output storage. EM values give the minimum passing interpreter stack limit. CP/M values use the minimum observed stack pointer below the standard 512-byte application stack top. Each language runtime and caller has its own stack requirements.

```sh
python3 tools/generate-ack-bindings.py --check
python3 tools/test-base64_encode-ack.py --target em22 --target em44
python3 tools/test-ack-pascal-modules.py --target em22 --target em44
python3 tools/test-ack-modules.py --target em22 --target em44
python3 tools/measure-base64_encode-ack.py --target em22 --target em44 --target cpm
python3 tools/measure-base64_encode-stack.py --target em22 --target em44 --target cpm
python3 tools/test-base64_encode-cowgol.py cgen --sanitize-alignment --cowgol "$COWGOL_SDK"
"$ACKDIR/bin/ack" -mem22 -Iinclude -o limits.e tests/base64_encode-ack/limits.c c/core/base64_encode.c
"$ACKDIR/lib/ack/em_int" limits.e
```

[ACK compiler and guest-runner setup](../.github/workflows/ack.yml) · [Cowgol Cgen, application Wasm and guest-runner setup](../.github/workflows/cowgol.yml)
