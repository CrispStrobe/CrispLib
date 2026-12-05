#
{ SPDX-License-Identifier: MIT }
program hexcheck(output);
#include "hex-type.p.inc"
var src, dst, wanted: clhexdata;
    i, written, status: integer;
    ok: boolean;
#ifdef CRISP_PASCAL_ONLY
#include "hex.p.inc"
#else
{ Call the generated external procedure. }
#include "hex-external.p.inc"
#endif

procedure probe(length, capacity, wantstatus, count: integer);
var j: integer;
begin
  for j := 1 to 16 do dst[j] := chr(210);
  written := 99; status := 99;
  clhexdecode(src, length, dst, capacity, written, status);
  if (status <> wantstatus) or (written <> count) then ok := false;
  for j := 1 to count do if dst[j] <> wanted[j] then ok := false;
  for j := count+1 to 16 do if dst[j] <> chr(210) then ok := false
end;

function asciiDigit(n: integer): char;
begin
  if n < 10 then asciiDigit := chr(48 + n)
  else asciiDigit := chr(97 + n - 10)
end;

begin
  ok := true;
  for i := 0 to 255 do
  begin
    src[1] := asciiDigit(i div 16); src[2] := asciiDigit(i mod 16);
    wanted[1] := chr(i); probe(2, 1, 0, 1)
  end;
  probe(-1, 0, 1, 0); probe(17, 0, 1, 0);
  probe(0, -1, 1, 0); probe(0, 17, 1, 0);
  src[1] := 'A'; src[2] := '0'; src[3] := '0'; src[4] := 'f';
  clhexdecode(src, 4, src, 2, written, status);
  if (status <> 0) or (written <> 2) or (ord(src[1]) <> 160) or
     (ord(src[2]) <> 15) or (src[3] <> '0') or (src[4] <> 'f') then ok := false;
  { SHARED CASES }
  if ok then writeln('HEX OK') else writeln('HEX FAILED')
end.
