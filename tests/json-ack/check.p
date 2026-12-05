#
{ SPDX-License-Identifier: MIT }
program jsoncheck(output);
#include "json-type.p.inc"
var src: cljsondata;
    ok: boolean;
    first, limit: integer;
#include "json-external.p.inc"
procedure probe(n, capacity, expected: integer);
var result: integer;
begin
  result := 99;
  cljsontokens(src, n, capacity, result);
  if result <> expected then ok := false
end;
function tokenField(n, index, field: integer): integer;
var result: integer;
begin
  result := 99;
  cljsontokenfield(src, n, index, field, result);
  tokenField := result
end;
begin
  ok := true;
  src[1] := '['; src[2] := '['; src[3] := '"'; src[4] := 'a';
  src[5] := 'b'; src[6] := '"'; src[7] := ']'; src[8] := ']';
  first := tokenField(8, 2, 1); limit := tokenField(8, 2, 2);
  if (first <> 3) or (limit <> 5) then ok := false
  else if (src[first+1] <> 'a') or (src[limit] <> 'b') then ok := false;
  if (tokenField(8, 2, 0) <> 3) or (tokenField(8, 2, 3) <> 0)
     or (tokenField(8, 1, 3) <> 1) or (tokenField(8, 3, 0) <> -4)
     or (tokenField(8, -1, 0) <> -4) or (tokenField(8, 0, 4) <> -4)
     or (tokenField(1, 0, 0) <> -2) then ok := false;
  src[2] := '}';
  if tokenField(2, 0, 0) <> -1 then ok := false;
  probe(-1, 0, -4);
  probe(128, 0, -4);
  { SHARED CASES }
  if ok then writeln('JSON OK') else writeln('JSON FAILED')
end.
