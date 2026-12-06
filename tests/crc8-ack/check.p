#
{ SPDX-License-Identifier: MIT }
program check(output);
var ok: boolean; i, state: integer;
#ifdef CRISP_PASCAL_ONLY
#include "crc8.p.inc"
#else
{ Select the linked C provider. }
#include "crc8-external.p.inc"
#endif
procedure Probe(a, b, expected: integer);
begin
  if clcrc8(a, b) <> expected then ok := false
end;
begin
  ok := true;
  { SHARED CASES }
  state := 0;
  for i := 49 to 57 do state := clcrc8(state, i);
  if ok and (state = 244) then writeln('CRC8 OK') else writeln('CRC8 FAILED')
end.
