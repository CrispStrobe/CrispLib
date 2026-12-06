{ SPDX-License-Identifier: MIT }
program hexroundtrip(output);
#include "hexencode-type.p.inc"
var src, encoded: clhexencdata;
    length, status, i: integer;
#include "hexencode.p.inc"

procedure decode;
#include "hex-type.p.inc"
var text, decoded: clhexdata;
    j, written, result: integer;
#include "hex.p.inc"
begin
  for j := 1 to length do text[j] := encoded[j];
  clhexdecode(text, length, decoded, 3, written, result);
  writeln(result:1, ' ', written:1);
  writeln(ord(decoded[1]):1, ' ', ord(decoded[2]):1, ' ', ord(decoded[3]):1)
end;

begin
  src[1] := chr(0); src[2] := chr(255); src[3] := chr(128);
  clhexencode(src, 3, encoded, 5, length, status);
  writeln(status:1, ' ', length:1);
  clhexencode(src, 3, encoded, 6, length, status);
  writeln(status:1, ' ', length:1);
  for i := 1 to length do write(encoded[i]);
  writeln;
  decode
end.
