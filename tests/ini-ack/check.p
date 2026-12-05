#
{ SPDX-License-Identifier: MIT }
program inicheck(output);
#include "ini-type.p.inc"
var src: clinidata;
    ok: boolean;
#include "ini-external.p.inc"
procedure probe(n, capacity, field, expected: integer);
var result: integer;
begin
  result := 99;
  clinifield(src, n, capacity, field, result);
  if result <> expected then ok := false
end;
begin
  ok := true;
  probe(-1, 0, -1, -4);
  { SHARED CASES }
  if ok then writeln('INI OK') else writeln('INI FAILED')
end.
