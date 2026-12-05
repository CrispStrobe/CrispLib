#
{ SPDX-License-Identifier: MIT }
program lowerbound(output);
#include "search-type.p.inc"
var items: clsearchdata;
    words: array[0..6] of integer;
    minimum, i: integer;
    ok: boolean;
#ifdef CRISP_PASCAL_ONLY
#include "search.p.inc"
#else
{ Bind to the C provider through the ACK integer-array adapter. }
#include "search-external.p.inc"
#endif

procedure probe(length, key, wantpos, wantfound, wantstatus: integer);
var j: integer;
begin
  for j := 0 to 6 do words[j] := 12345;
  clsearch(items, length, key, words[1], words[3], words[5]);
  if (words[1] <> wantpos) or (words[3] <> wantfound) or
     (words[5] <> wantstatus) or (words[0] <> 12345) or
     (words[2] <> 12345) or (words[4] <> 12345) or (words[6] <> 12345)
    then ok := false
end;

begin
  ok := true;
  minimum := -32767; minimum := minimum - 1;
  items[0] := minimum; items[1] := -7; items[2] := -7;
  items[3] := 0; items[4] := 32767;
  probe(0, 0, 0, 0, 0);
  probe(5, minimum, 0, 1, 0);
  probe(5, -7, 1, 1, 0);
  probe(5, -6, 3, 0, 0);
  probe(5, 32767, 4, 1, 0);
  probe(4, 32767, 4, 0, 0);
  probe(-1, 0, 12345, 12345, 1);
  probe(17, 0, 12345, 12345, 1);
  for i := 0 to 15 do items[i] := 3;
  probe(16, 2, 0, 0, 0);
  probe(16, 3, 0, 1, 0);
  probe(16, 4, 16, 0, 0);
  if maxint > 32767 then
  begin
    probe(1, maxint, 12345, 12345, 1);
    items[0] := maxint;
    probe(1, 3, 12345, 12345, 1)
  end;
  { COMMON SEARCH VECTORS }
  if ok then writeln('SEARCH OK') else writeln('SEARCH FAILED')
end.
