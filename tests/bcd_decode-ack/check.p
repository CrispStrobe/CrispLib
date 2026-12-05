#
{ SPDX-License-Identifier: MIT }
program check(output);
var tens, units, expected: integer;
    ok: boolean;
#ifdef CRISP_PASCAL_ONLY
#include "bcd_decode.p.inc"
function clbcddecode(value: integer): integer;
begin clbcddecode := CrispBCDDecode(value) end;
#else
{ The linked ACK implementation uses the generated foreign declaration. }
#include "bcddecode-external.p.inc"
#endif
procedure Probe(value, wanted: integer);
begin
  if clbcddecode(value) <> wanted then ok := false
end;
begin
  ok := true;
  { SHARED CASES }
  for tens := 0 to 15 do
    for units := 0 to 15 do begin
      expected := -1;
      if (tens <= 9) and (units <= 9) then expected := tens * 10 + units;
      Probe(tens * 16 + units, expected)
    end;
  Probe(maxint, -1);
  if clbcddecode(35) * 60 + clbcddecode(89) <> 1439 then ok := false;
  if ok then writeln('BCD OK') else writeln('BCD FAILED')
end.
