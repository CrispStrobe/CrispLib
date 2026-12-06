#
{ SPDX-License-Identifier: MIT }
program gcd(output);
var ok: boolean;
#ifdef CRISP_PASCAL_ONLY
#include "gcd.p.inc"
#else
{ Integer result from the linked C provider. }
#include "gcd-external.p.inc"
#endif
procedure Probe(a, b, expected: integer);
begin
  if clgcd(a, b) <> expected then ok := false
end;
begin
  ok := true;
  { SHARED CASES }
  if maxint > 32767 then Probe(maxint, 2, -1);
  if ok then writeln('GCD OK') else writeln('GCD FAILED')
end.
