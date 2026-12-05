#
{ SPDX-License-Identifier: MIT }
program hexenccheck(output);
#include "hexencode-type.p.inc"
var src, dst, wanted: clhexencdata;
    written, status, digit: integer;
    alphabet: packed array[1..16] of char;
    ok: boolean;
#ifdef CRISP_PASCAL_ONLY
#include "hexencode.p.inc"
#else
{ Call the generated external procedure. }
#include "hexencode-external.p.inc"
#endif

procedure probe(length, capacity, wantstatus, count: integer);
var j: integer;
begin
  for j := 1 to 16 do dst[j] := chr(210);
  written := 99; status := 99;
  clhexencode(src, length, dst, capacity, written, status);
  if (status <> wantstatus) or (written <> count) then ok := false;
  for j := 1 to count do if dst[j] <> wanted[j] then ok := false;
  for j := count+1 to 16 do if dst[j] <> chr(210) then ok := false
end;

begin
  ok := true;
  probe(-1, 0, 1, 0); probe(17, 0, 1, 0);
  probe(0, -1, 1, 0); probe(0, 17, 1, 0);
  src[1] := chr(0); src[2] := chr(255); src[3] := chr(128); src[4] := '!';
  clhexencode(src, 4, src, 8, written, status);
  if (status <> 0) or (written <> 8) or (src[1] <> '0') or (src[2] <> '0') or
     (src[3] <> 'f') or (src[4] <> 'f') or (src[5] <> '8') or (src[6] <> '0') or
     (src[7] <> '2') or (src[8] <> '1') then ok := false;
  alphabet := '0123456789abcdef';
  for digit := 0 to 255 do
  begin
    src[1] := chr(digit);
    wanted[1] := alphabet[digit div 16 + 1];
    wanted[2] := alphabet[digit mod 16 + 1];
    probe(1, 2, 0, 2)
  end;
  { SHARED CASES }
  if ok then writeln('HEX ENCODE OK') else writeln('HEX ENCODE FAILED')
end.
