#
{ SPDX-License-Identifier: MIT }
program popcount16(output);
var ok: boolean;
#ifdef CRISP_PASCAL_ONLY
#include "popcount16.p.inc"
#else
{ Integer result from the linked C provider. }
#include "popcount16-external.p.inc"
#endif
procedure Probe(a, b, expected: integer);
begin
  if clpopcount16(a, b) <> expected then ok := false
end;
begin
  ok := true;
  { SHARED CASES }
  if maxint > 255 then Probe(maxint, 2, -1);
  if ok then writeln('POP16 OK') else writeln('POP16 FAILED')
end.
