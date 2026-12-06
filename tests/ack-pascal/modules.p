#
{ SPDX-License-Identifier: MIT }
program modules(output);
#include "crisplib-types.p.inc"
var values: clsortdata;
    bytes: clcrcdata;
#ifdef CRISP_C_PARSERS
    text: cljsondata;
#endif
    keys: array[0..6] of integer;
    i, j, lowindex, highindex, pos, found, hi, lo, status: integer;
    ok: boolean;
#include "providers.p.inc"

begin
  hi := 255; lo := 255;
  clcrcstep(hi, lo, 65, status);
  ok := (status = 0) and (hi = 185) and (lo = 21);
  for i := 1 to 9 do bytes[i] := chr(48 + i);
  hi := 255; lo := 255;
  clcrcblock(hi, lo, bytes, 9, status);
  ok := ok and (status = 0) and (hi = 41) and (lo = 177);
  ok := ok and (clpopcount16(hi, lo) = 7);
  keys[0] := -32767; keys[0] := keys[0] - 1;
  keys[1] := -32767; keys[2] := -1; keys[3] := 0; keys[4] := 1;
  keys[5] := 32766; keys[6] := 32767;
  for i := 0 to 6 do
    for j := 0 to 6 do
    begin
      values[0] := keys[i]; values[1] := keys[j];
      clsearch(values, 1, keys[j], pos, found, status);
      if (status <> 0) or (pos <> ord(i < j)) or (found <> ord(i = j)) then ok := false;

      if i < j then begin lowindex := i; highindex := j end
      else begin lowindex := j; highindex := i end;
      clsort(values, 2, 0, 2, status);
      if (status <> 0) or (values[0] <> keys[lowindex]) or
         (values[1] <> keys[highindex]) then ok := false;

      clsearch(values, 2, keys[highindex], pos, found, status);
      if (status <> 0) or (found <> 1) or (pos <> ord(i <> j)) then ok := false
    end;
  ok := ok and (clprngnext(clprngnext(2)) = 28213);
  ok := ok and (clprngnext(clmonthdays(2000, 2)) = 4959);
  ok := ok and (clprngnext(cldatevalid(2000, 2, 29)) = 171);
  ok := ok and (clisqrt(clprngnext(1)) = 13);
  ok := ok and (clceildiv(clprngnext(1), 16) = 11);
  ok := ok and (clgcd(clprngnext(1), 72) = 9);
#ifdef CRISP_BCD_PASCAL
  ok := ok and (clprngnext(CrispBCDDecode(18)) = 2052);
#else
  ok := ok and (clprngnext(clbcddecode(18)) = 2052);
#endif
  bytes[1] := '0'; bytes[2] := '0'; bytes[3] := 'f'; bytes[4] := 'F';
  clhexdecode(bytes, 4, bytes, 2, pos, status);
  ok := ok and (status = 0) and (pos = 2) and (ord(bytes[1]) = 0) and (ord(bytes[2]) = 255);
#ifdef CRISP_C_PARSERS
  text[1] := chr(10); text[2] := 'n'; text[3] := chr(10);
  text[4] := 'n'; text[5] := '='; text[6] := '2';
  clinifield(text, 6, 1, 0, pos);
  ok := ok and (pos = 50);
  text[1] := '['; text[2] := '1'; text[3] := ']';
  cljsontokens(text, 3, pos-48, status);
  ok := ok and (status = 2);
#endif
  ok := ok and (clq8mul(ord(bytes[2]), -128) = -128);
  bytes[1] := chr(0); bytes[2] := chr(255);
  clb64encode(bytes, 2, bytes, 4, pos, status);
  ok := ok and (status = 0) and (pos = 4) and (bytes[1] = 'A') and
        (bytes[2] = 'P') and (bytes[3] = '8') and (bytes[4] = '=');
  clb64decode(bytes, pos, bytes, 2, pos, status);
  ok := ok and (status = 0) and (pos = 2);
  hi := 255; lo := 255;
  clhexencode(bytes, pos, bytes, 4, pos, status);
  ok := ok and (status = 0) and (pos = 4) and (bytes[3] = 'f');
  clhexdecode(bytes, pos, bytes, 2, pos, status);
  ok := ok and (status = 0) and (pos = 2);
  clcrcblock(hi, lo, bytes, pos, status);
  ok := ok and (status = 0) and (hi = 3) and (lo = 255);
  ok := ok and (clcrc8(clcrc8(0, ord(bytes[1])), ord(bytes[2])) = 243);
  if ok then writeln('PASCAL MODULES OK') else writeln('PASCAL MODULES FAILED')
end.
