#
{ SPDX-License-Identifier: MIT }
program ceildiv(output);
var ok: boolean;
#ifdef CRISP_PASCAL_ONLY
#include "ceildiv.p.inc"
#else
{ Integer result from the linked C provider. }
#include "ceildiv-external.p.inc"
#endif
procedure Probe(a, b, expected: integer);
begin
  if clceildiv(a, b) <> expected then ok := false
end;
begin
  ok := true;
  { SHARED CASES }
  Probe(clceildiv(32767,128),16,16);
  if maxint > 32767 then begin Probe(maxint, 2, -1); Probe(0, maxint, -1) end;
  if ok then writeln('CEILDIV OK') else writeln('CEILDIV FAILED')
end.
