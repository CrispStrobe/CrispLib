#
{ SPDX-License-Identifier: MIT }
program b64check(output);
#include "base64-type.p.inc"
var src, dst, wanted: clb64data;
    written, status, digit: integer;
    alphabet: packed array[1..64] of char;
    ok: boolean;
#ifdef CRISP_PASCAL_ONLY
#include "base64.p.inc"
#else
{ Call the generated external procedure. }
#include "base64-external.p.inc"
#endif

procedure probe(length, capacity, wantstatus, count: integer);
var j: integer;
begin
  for j := 1 to 16 do dst[j] := chr(210);
  written := 99; status := 99;
  clb64decode(src, length, dst, capacity, written, status);
  if (status <> wantstatus) or (written <> count) then ok := false;
  for j := 1 to count do if dst[j] <> wanted[j] then ok := false;
  for j := count+1 to 16 do if dst[j] <> chr(210) then ok := false
end;

begin
  ok := true;
  probe(-1, 0, 1, 0); probe(17, 0, 1, 0);
  probe(0, -1, 1, 0); probe(0, 17, 1, 0);
  src[1] := 'A'; src[2] := 'P'; src[3] := '8'; src[4] := '=';
  clb64decode(src, 4, src, 2, written, status);
  if (status <> 0) or (written <> 2) or (ord(src[1]) <> 0) or
     (ord(src[2]) <> 255) or (src[3] <> '8') or (src[4] <> '=') then ok := false;
  alphabet := 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/';
  for digit := 0 to 63 do
  begin
    src[1] := alphabet[digit+1]; src[2] := src[1];
    src[3] := src[1]; src[4] := src[1];
    wanted[1] := chr(digit*4 + digit div 16);
    wanted[2] := chr((digit mod 16)*16 + digit div 4);
    wanted[3] := chr((digit mod 4)*64 + digit);
    probe(4, 3, 0, 3);
    src[3] := '='; src[4] := '=';
    if digit mod 16 = 0 then probe(4, 1, 0, 1) else probe(4, 1, 1, 0);
    src[3] := src[1];
    if digit mod 4 = 0 then probe(4, 2, 0, 2) else probe(4, 2, 1, 0)
  end;
  { SHARED CASES }
  if ok then writeln('BASE64 OK') else writeln('BASE64 FAILED')
end.
