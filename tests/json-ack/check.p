#
{ SPDX-License-Identifier: MIT }
program jsoncheck(output);
#include "json-type.p.inc"
var src: cljsondata;
    ok: boolean;
#include "json-external.p.inc"
procedure probe(n, capacity, expected: integer);
var result: integer;
begin
  result := 99;
  cljsontokens(src, n, capacity, result);
  if result <> expected then ok := false
end;
begin
  ok := true;
  probe(-1, 0, -4);
  probe(128, 0, -4);
  { SHARED CASES }
  if ok then writeln('JSON OK') else writeln('JSON FAILED')
end.
