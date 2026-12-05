# Packed BCD byte decoding

A packed binary-coded decimal (BCD) byte stores its tens digit in the high nibble and its units digit in the low nibble. For example, the byte `0x42` (decimal 66) represents the decimal number 42. This module decodes one unsigned byte at a time.

| Input | Result | Reason |
| --- | ---: | --- |
| `0x00`, `0x09`, `0x10` | 0, 9, 10 | Leading zeroes are valid. |
| `0x42`, `0x99` | 42, 99 | Each nibble is a decimal digit. |
| `0x1A`, `0xA1`, `0xFF` | −1 | At least one digit exceeds 9. |
| −1, 256, 65536 in a wide caller | −1 | The input is outside the byte range. |

The provider takes an integer, uses no heap or persistent state, and returns an integer. Zero is a valid result. The result −1 is reserved for invalid data. Register-specific status bits and restrictions such as a maximum of 59 minutes belong to the calling application. [C declaration](../include/crisp/bcd_decode.h) · [Standalone Pascal](../pascal/core/bcd_decode.p.inc) · [Shared vectors](../tests/vectors/bcd_decode.tsv)

## Calling the decoder

Each call below decodes the same input byte, written as decimal 66 where convenient.

| Caller | Call returning 42 | Integration |
| --- | --- | --- |
| C89 and later | `crisp_bcd_decode(0x42)` | Include `<crisp/bcd_decode.h>` and link `c/core/bcd_decode.c`. |
| Pascal | `CrispBCDDecode(66)` or `clbcddecode(66)` | Include `pascal/core/bcd_decode.p.inc` for the standalone provider. For ACK's C route use `bindings/ack/bcddecode-external.p.inc`, the adapter and the C provider. |
| ACK Modula-2 | `clbcddecode(66)` | Import the procedure from `CrispBCD` and link the ACK adapter and C provider. |
| ACK BASIC | `A% = 66` then `CALL clbbcddecode(A%,R%)` | The call writes 42 to `R%`. The same variable may hold the input and result. |
| Cowgol | `ClBCDDecode(66)` | Include the matching Cgen, EM22 or EM44 `bcd_decode.coh`; link the C provider. |
| CrispBASIC | `FNclbcddecode(&42)` | Compile with `--emit-c --allow-crisplib-bcd-decode`. For a browser interpreter build set `CRISPLIB_BCD_DECODE_ROOT` to the SDK. |
| CrispLogo | `print clbcddecode 66` | Set `CRISPLIB_BCD_DECODE_ROOT` for the CMake build or select `--with-crisplib-bcd-decode` when building the browser interpreter. The JavaScript export is self-contained. |
| Brickwright JavaScript | `crispLib.bcdDecode(0x42)` | The Code-tab worker loads the embedded C provider on first use. |
| Brickwright Python | `from crisplib import bcd_decode` then `bcd_decode(0x42)` | The Skulpt binding uses the same Wasm provider. |

The BASIC and Logo numeric bindings return −1 for a fractional input in the tested rich profiles. The JavaScript and Python console bindings require an integer and raise `TypeError` for fractions, booleans and strings. Both workers check wide integers before converting them to Wasm's 32-bit argument.

For a clock with two packed registers, `crisp_bcd_decode(0x23) * 60 + crisp_bcd_decode(0x59)` gives 1,439 minutes since midnight. Check each decoded value before using live device data. [BASIC program](../tests/bcd_decode-basic/combined.bas) · [Logo program](../tests/bcd_decode-logo/combined.lgo) · [Qualification and target costs](../reports/2026-12-05/bcd_decode.md)
