#
{ SPDX-License-Identifier: MIT }
program rangesort(output);
#include "sort-type.p.inc"
var items: clsortdata;
    minimum, i: integer;
    guard: array[0..2] of integer;
    ok: boolean;
#ifdef CRISP_PASCAL_ONLY
#include "sort.p.inc"
#else
{ Call the shared C sorter through the ACK integer-array adapter. }
#include "sort-external.p.inc"
#endif

procedure Probe(n, first, limit, wanted: integer);
begin
  guard[0] := 743; guard[1] := 211; guard[2] := 932;
  clsort(items, n, first, limit, guard[1]);
  if (guard[0] <> 743) or (guard[1] <> wanted) or (guard[2] <> 932) then ok := false
end;
procedure Expect(i, value: integer);
begin if items[i] <> value then ok := false end;

begin
  ok := true;
  minimum := -32767; minimum := minimum - 1;
  items[0] := 3; items[1] := -4;
  Probe(2, -1, 2, 1); Probe(2, 2, 1, 1); Probe(2, 0, 3, 1);
  Probe(-1, 0, 0, 1); Probe(17, 0, 0, 1);
  Expect(0, 3); Expect(1, -4);
  if maxint > 32767 then
  begin
    items[2] := maxint;
    Probe(3, 0, 2, 1); Expect(0, 3); Expect(1, -4); Expect(2, maxint)
  end;
  for i := 0 to 15 do items[i] := 15 - i;
  Probe(16, 0, 16, 0);
  for i := 0 to 15 do Expect(i, i);
  { SHARED CASES }
  if ok then writeln('SORT OK') else writeln('SORT FAILED')
end.
