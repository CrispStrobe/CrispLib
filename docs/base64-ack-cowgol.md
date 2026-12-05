# Base64 in ACK and Cowgol

Decode `AP8=` to the two bytes 0 and 255. Passing those bytes to CRC-16/CCITT-FALSE with the default initial state gives `03FF`. The [composed Pascal program](../tests/ack-pascal/modules.p), [Modula-2 program](../tests/ack-modules/all.mod), [ACK BASIC program](../tests/ack-modules/all.bas) and [Cowgol program](../tests/base64-cowgol/combined.cow) exercise this sequence through their own language runtimes.

| Language | Entry point | Buffer contract |
| --- | --- | --- |
| ACK Pascal | `clb64decode(source, length, dest, capacity, written, status)` | Two `clb64data` packed character blocks indexed from 1 through 16. Choose the standalone Pascal body or a generated external declaration and the C provider. |
| ACK Modula-2 | `CrispBase64.clb64decode(source, length, dest, capacity, written, status)` | Two `CrispBase64.Block` values indexed from 0 through 15. The shared `CrispTypes.ByteBlock` also fits CRC. |
| ACK BASIC | `CALL clbb64(A%(0),N%,B%(0),C%,W%,S%)` | Integer arrays. Supply accessible ranges of N% and C% elements, each from 0 through 16. The adapter checks every input integer is between 0 and 255 before packing it. |
| Cowgol | `(status, written) := ClBase64Decode(&source[0], n, &dest[0], cap);` | Caller-owned byte ranges with unsigned 16-bit lengths. Include `base64.coh` from the Cgen, EM22 or EM44 bindings directory matching the selected compiler route. |

Status 0 reports success and the number of decoded bytes. Status 1 reports malformed text, out-of-range arguments or partial overlap. Status 2 reports well-formed input too large for the destination. Both errors return a zero count and preserve the destination. Successful exact in-place decoding preserves the unused tail. On ACK a complete 16-character encoded block produces up to 12 bytes. The Cowgol fixtures also decode 344 characters into 258 bytes to check the width of both count arguments and the returned count.

## Standalone Pascal example

```pascal
#
program decode(output);
#include "base64-type.p.inc"
var bytes: clb64data;
    count, status: integer;
#include "base64.p.inc"
begin
  bytes[1] := 'A'; bytes[2] := 'P'; bytes[3] := '8'; bytes[4] := '=';
  clb64decode(bytes, 4, bytes, 2, count, status);
  if status = 0 then writeln(count:1, ' ', ord(bytes[1]):1, ' ', ord(bytes[2]):1)
end.
```

With an ACK installation in `ACKDIR`, compile this as `decode.p` and run it from the supplier checkout. Its expected output is `2 0 255`.

```sh
"$ACKDIR/bin/ack" -mem22 -Ipascal/core -o decode.e decode.p
"$ACKDIR/lib/ack/em_int" decode.e
```

For C-backed Pascal, include `base64-external.p.inc` in place of `base64.p.inc`, add `-Ibindings/ack -Iinclude` and link `bindings/ack/base64_adapter.c` and `c/core/base64.c`. For Modula-2 use `CrispTypes.def` and `CrispBase64.def` with those same C files. ACK BASIC uses the integer-array adapter in the same translation unit. The generated Pascal and Modula-2 declarations are checked by `python3 tools/generate-ack-bindings.py --check`.

## Executed qualification

The 31 shared vectors exercise one-, two- and three-byte tails, binary data, malformed padding and pad bits, length and capacity errors, and failure preservation. Pascal additionally checks all 64 alphabet characters in all four positions and all possible low-bit patterns in the final sextet with one or two padding bytes. ACK BASIC checks integer conversion, both partial overlap directions, exact in-place, and adjacent active ranges. On EM22 and CP/M-80 removing the C provider causes the foreign Pascal, Modula-2 and ACK BASIC programs to fail to link at `cl_base64_decode`. Cowgol checks missing-provider linkage before each solo and composed application.

| Guest | Baseline image | With unused archive | With decoder | Added bytes | Direct application stack, baseline → called |
| --- | ---: | ---: | ---: | ---: | --- |
| EM22 | 1,613 | 1,613 | 2,241 | 628 | 55 → 105 bytes |
| EM44 | 1,887 | 1,887 | 2,523 | 636 | 99 → 195 bytes |
| Linux i386 | 3,934 | 3,934 | 4,776 | 842 | |
| CP/M-80 | 5,391 | 5,391 | 6,664 | 1,273 | 22 → 62 bytes |
| DOS86 | 2,954 | 2,954 | 3,716 | 762 | |

The archive probe byte-compared baseline and unused-archive images, linked the called variant and ran all three. The Wasm-hosted EM22/EM44 runners executed the corresponding EM images too. The stack probe ran a direct C application with success, short destination, partial overlap and invalid pad bits. EM figures give the minimum passing interpreter stack limit. The CP/M figure gives the lowest observed stack pointer on those paths with the standard 512-byte startup reservation. The larger language fixtures have their own runtime and stack requirements.

```sh
python3 tools/test-base64-ack.py --target em22 --target em44
python3 tools/test-ack-pascal-modules.py --target em22 --target em44
python3 tools/test-ack-modules.py --target em22 --target em44
python3 tools/measure-base64-ack.py --target em22 --target em44 --target cpm
python3 tools/measure-base64-stack.py --target em22 --target em44 --target cpm
python3 tools/test-base64-cowgol.py cgen --sanitize-alignment --cowgol "$COWGOL_SDK"
```

The [ACK workflow](../.github/workflows/ack.yml) sets up the pinned compiler and seven guest routes. The [Cowgol workflow](../.github/workflows/cowgol.yml) covers the native and application Wasm Cgen builds plus the seven ACK guest routes.
