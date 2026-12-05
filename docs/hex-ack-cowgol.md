# Hexadecimal byte decoding in ACK languages and Cowgol

The input consists of ASCII digit pairs. For example, the six characters `00aFff` produce the three bytes 0, 175 and 255. Each caller supplies input storage, input length, writable output storage and output capacity. Success returns status 0 and the number of decoded bytes. Invalid input returns 1. Valid input with insufficient capacity returns 2. Both failures set the written count to zero and preserve every output byte.

| Caller | Callable form | Storage and limits |
| --- | --- | --- |
| ACK Pascal | `clhexdecode(src, length, dst, capacity, written, status)` | Both blocks have the generated `clhexdata` type, a packed array indexed from 1 to 16. Scalar lengths, counts and statuses use native integers. |
| ACK Modula-2 | `CrispHex.clhexdecode(src, length, dst, capacity, written, status)` | The generated `CrispHex.Block` aliases `CrispTypes.ByteBlock`, an array indexed from 0 to 15. Link the ACK adapter and C core. |
| ACK BASIC | `CALL clbhex(A%(0),N%,B%(0),C%,W%,S%)` | Each buffer element is an integer. Supply at least N accessible source elements and C accessible destination elements. Pass lengths and capacities in 0 through 16. The adapter checks each source element before narrowing it to a byte. |
| Cowgol | `(status, written) := ClHexDecode(&src[0], length, &dst[0], capacity);` | The pointers address byte elements. Length, capacity and written use `uint16`, and status uses `uint8`. Supply storage for the requested ranges. |
| ACK C | `cl_hex_decode(src, length, dst, capacity, &written)` | The header uses the target's `cl_size` for the two lengths and the written count. |

Passing the same block as source and destination decodes in place. Pascal and Modula-2 pass whole blocks. BASIC, Cowgol and C can also pass a slice. A partial overlap between the input and the bytes the call would write returns status 1. For all routes, keep the written count and status separate from each other and from the buffers. Compare and process exactly the returned count, including embedded zero and high bytes. [Public header](../include/crisp/hex.h) · [ACK adapter](../bindings/ack/hex_adapter.c)

## Standalone and C-backed Pascal

This standalone example prints `2 0 255`. Supply both `pascal/core` and `bindings/ack` on the ACK include path when composing several modules. The combined declarations in `crisplib-types.p.inc` give CRC and hex the same Pascal byte-block type.

```pascal
#
program example(output);
#include "hex-type.p.inc"
var bytes: clhexdata;
    written, status: integer;
#include "hex.p.inc"
begin
  bytes[1] := '0'; bytes[2] := '0'; bytes[3] := 'f'; bytes[4] := 'F';
  clhexdecode(bytes, 4, bytes, 2, written, status);
  if status = 0 then writeln(written:1, ' ', ord(bytes[1]):1, ' ', ord(bytes[2]):1)
end.
```

To use the C provider, include `hex-external.p.inc` in place of `hex.p.inc` and link `bindings/ack/hex_adapter.c` and `c/core/hex.c`. The standalone implementation validates every digit before writing the first byte. The BASIC adapter uses two temporary 16-byte arrays to convert between machine-word integers and packed bytes. It copies back exactly the decoded prefix after a successful call. [Standalone provider](../pascal/core/hex.p.inc) · [Generated ACK declarations](../abi/bindings/ack-v1.json)

## Execution coverage

Standalone Pascal, C-backed Pascal, Modula-2 and ACK BASIC run the same vectors through native EM22 and EM44, Wasm-hosted EM22 and EM44, emulated CP/M-80 and DOS86, and Linux i386 under QEMU. Both Pascal configurations additionally decode all 256 byte values. The tests check the written count, output bytes and untouched tail. The native EM22 links for each C-backed caller also check that omitting the provider produces an unresolved symbol. [Shared vectors](../tests/vectors/hex.tsv) · [ACK decoder replay](../tools/test-hex-ack.py)

Cowgol runs the vector fixture and a five-module application on nine routes. The native Cgen route traps unaligned accesses. Both Cgen routes use a C-local `cl_size` for the written result. Direct EM uses a two-byte count on EM22 and a four-byte count on EM44, then returns the result as a Cowgol `uint16`. A 514-character input writes 257 output bytes and preserves the next byte. The fixtures also exercise exact in-place decoding and a rejected one-byte shift. [Cowgol fixture](../tests/hex-cowgol/hex.cow) · [Cowgol runner and toolchain setup](cowgol.md#replay)

The combined ACK applications use all five modules on the same seven target routes. Pascal exercises all-native and all-C-backed programs, plus one with native sorting and hex decoding alongside C-backed CRC, search and PRNG. The other combined callers are C, Modula-2 and BASIC. [Combined ACK programs](../tools/test-ack-modules.py) · [Combined Pascal programs](../tools/test-ack-pascal-modules.py) · [Combined Cowgol program](../tests/hex-cowgol/combined.cow)

With the ACK and Cowgol toolchains and runners from the workflows, these commands replay the standalone and combined cases. For direct Cowgol target runs, use the same arguments as the previous modules in the workflow. [ACK workflow](../.github/workflows/ack.yml) · [Cowgol workflow](../.github/workflows/cowgol.yml)

```sh
for replay in test-hex-ack test-ack-modules test-ack-pascal-modules; do
  python3 "tools/$replay.py" --ack "$ACKDIR" --target em22 --target em44 \
    --target em22-wasm --target em44-wasm --em-package "$CRISP_EM_PACKAGE" \
    --target linux386 --qemu-i386 "$(command -v qemu-i386)" \
    --target cpm --cpm-runner "$ACK_CPM_EMU" \
    --target msdos86 --brickwright-gui "$CRISP_BRICK_GUI"
done
python3 tools/test-hex-cowgol.py cgen --cowgol "$COWGOL_SDK" --sanitize-alignment
python3 tools/test-hex-cowgol.py wasm --cowgol "$COWGOL_SDK"
```
