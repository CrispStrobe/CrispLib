#
{ SPDX-License-Identifier: MIT }
program b64enccheck(output);
#include "base64encode-type.p.inc"
var src, dst, wanted: clb64encdata;
    written, status, digit: integer;
    alphabet: packed array[1..64] of char;
    ok: boolean;
#ifdef CRISP_PASCAL_ONLY
#include "base64encode.p.inc"
#else
{ Call the generated external procedure. }
#include "base64encode-external.p.inc"
#endif

procedure probe(length, capacity, wantstatus, count: integer);
var j: integer;
begin
  for j := 1 to 16 do dst[j] := chr(210);
  written := 99; status := 99;
  clb64encode(src, length, dst, capacity, written, status);
  if (status <> wantstatus) or (written <> count) then ok := false;
  for j := 1 to count do if dst[j] <> wanted[j] then ok := false;
  for j := count+1 to 16 do if dst[j] <> chr(210) then ok := false
end;

begin
  ok := true;
  probe(-1, 0, 1, 0); probe(17, 0, 1, 0);
  probe(0, -1, 1, 0); probe(0, 17, 1, 0);
  src[1] := chr(0); src[2] := chr(255); src[3] := chr(128); src[4] := '!';
  clb64encode(src, 4, src, 8, written, status);
  if (status <> 0) or (written <> 8) or (src[1] <> 'A') or (src[2] <> 'P') or
     (src[3] <> '+') or (src[4] <> 'A') or (src[5] <> 'I') or (src[6] <> 'Q') or
     (src[7] <> '=') or (src[8] <> '=') then ok := false;
  alphabet := 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/';
  for digit := 0 to 255 do
  begin
    src[1] := chr(digit);
    wanted[1] := alphabet[digit div 4 + 1];
    wanted[2] := alphabet[(digit mod 4)*16 + 1];
    wanted[3] := '='; wanted[4] := '=';
    probe(1, 4, 0, 4)
  end;
  { SHARED CASES }
  if ok then writeln('BASE64 ENCODE OK') else writeln('BASE64 ENCODE FAILED')
end.
