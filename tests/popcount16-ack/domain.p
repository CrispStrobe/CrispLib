#
{ SPDX-License-Identifier: MIT }
program domain(output);
var high, low, n: integer;
    bits: array[0..255] of integer;
    ok: boolean;
#ifdef CRISP_PASCAL_ONLY
#include "popcount16.p.inc"
#else
{ Use the generated ACK foreign declaration. }
#include "popcount16-external.p.inc"
#endif
begin
  { Independent nibble table. Every case and loop counter fits EM22. }
  bits[0] := 0; bits[1] := 1; bits[2] := 1; bits[3] := 2;
  bits[4] := 1; bits[5] := 2; bits[6] := 2; bits[7] := 3;
  bits[8] := 1; bits[9] := 2; bits[10] := 2; bits[11] := 3;
  bits[12] := 2; bits[13] := 3; bits[14] := 3; bits[15] := 4;
  for n := 16 to 255 do bits[n] := bits[n div 16] + bits[n mod 16];
  ok := true;
  for high := 0 to 255 do
    for low := 0 to 255 do
      if clpopcount16(high, low) <> bits[high] + bits[low] then ok := false;
  if ok then writeln('DOMAIN OK') else writeln('DOMAIN FAILED')
end.
