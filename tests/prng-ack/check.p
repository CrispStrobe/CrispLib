#
{ SPDX-License-Identifier: MIT }
program prng(output);
var ok: boolean; state: integer;
#ifdef CRISP_PASCAL_ONLY
#include "prng.p.inc"
#else
{ Call the generated external function declaration. }
#include "prng-external.p.inc"
#endif
procedure Probe(seed, expected: integer);
begin
  if clprngnext(seed) <> expected then ok := false
end;
begin
  ok := true;
  { SHARED CASES }
  Probe(maxint, 0);
  if maxint > 32767 then begin state := 32767; Probe(state + state + 3, 0) end;
  state := -32767; Probe(state - 1, 0);
  state := clprngnext(1);
  if clprngnext(state) <> 29241 then ok := false;
  Probe(1, 171);
  if ok then writeln('PRNG OK') else writeln('PRNG FAILED')
end.
