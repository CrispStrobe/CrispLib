#
{ SPDX-License-Identifier: MIT }
program squaretest(output);
var ok: boolean;
#ifdef CRISP_PASCAL_ONLY
#include "isqrt.p.inc"
#else
{ Use the linked C provider through the generated ACK declaration. }
#include "isqrt-external.p.inc"
#endif
procedure Probe(value, expected: integer);
begin
  if clisqrt(value) <> expected then ok := false
end;
begin
  ok := true;
  { SHARED CASES }
  if maxint > 32767 then Probe(maxint, -1);
  if ok then writeln('ISQRT OK') else writeln('ISQRT FAILED')
end.
