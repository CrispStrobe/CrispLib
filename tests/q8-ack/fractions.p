#
{ SPDX-License-Identifier: MIT }
program fractions(output);
var a, b, whole, residue, rounded, upper, expected: integer;
    ok: boolean;
#ifdef CRISP_PASCAL_ONLY
#include "q8.p.inc"
#else
{ Select the generated external function declaration. }
#include "q8-external.p.inc"
#endif
begin
  ok := true;
  for a := 0 to 255 do begin
    { At column b, whole and residue hold a*b div 256 and a*b mod 256.
      Each new column needs one addition and at most one carry. }
    whole := 0; residue := 0;
    for b := 0 to 255 do begin
      rounded := whole;
      if residue >= 128 then rounded := rounded + 1;
      { Cover every fractional product with two nonzero integer parts. }
      expected := 512 + 2*a + b + rounded;
      if clq8mul(256+a, 512+b) <> expected then ok := false;
      if clq8mul(-(512+b), 256+a) <> -expected then ok := false;
      { Exercise the large high-byte cross term without overflowing 16 bits. }
      upper := 32512+a;
      expected := 127*b + rounded;
      if clq8mul(upper, -b) <> -expected then ok := false;
      if clq8mul(-b, -upper) <> expected then ok := false;
      residue := residue + a;
      if residue >= 256 then begin
        residue := residue - 256; whole := whole + 1
      end
    end
  end;
  if ok then writeln('Q8 FRACTIONS OK') else writeln('Q8 FRACTIONS FAILED')
end.
