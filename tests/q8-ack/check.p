#
{ SPDX-License-Identifier: MIT }
program q8(output);
var ok: boolean; x: integer;
#ifdef CRISP_PASCAL_ONLY
#include "q8.p.inc"
#else
#include "q8-external.p.inc"
#endif
procedure Probe(a, b, expected: integer);
begin
  if clq8mul(a, b) <> expected then ok := false
end;
begin
  ok := true;
  { SHARED CASES }
  if maxint > 32767 then begin
    x := 32767; x := x + 2;
    Probe(x, 256, 0); Probe(256, -x, 0)
  end;
  if ok then writeln('Q8 OK') else writeln('Q8 FAILED')
end.
