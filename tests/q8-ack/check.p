#
{ SPDX-License-Identifier: MIT }
program q8(output);
var ok: boolean; x, floor16: integer;
#ifdef CRISP_PASCAL_ONLY
#include "q8.p.inc"
#else
{ Use the linked C provider. }
#include "q8-external.p.inc"
#endif
procedure Probe(a, b, expected: integer);
begin
  if clq8mul(a, b) <> expected then ok := false
end;
begin
  ok := true;
  floor16 := -32767; floor16 := floor16 - 1;
  { SHARED CASES }
  if maxint > 32767 then begin
    x := 32767; x := x + 2;
    Probe(x, 256, 0); Probe(256, -x, 0)
  end;
  if ok then writeln('Q8 OK') else writeln('Q8 FAILED')
end.
