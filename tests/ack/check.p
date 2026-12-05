#
{ SPDX-License-Identifier: MIT }
program checksum(output);
#include "crc16-type.p.inc"
var hi, lo, status, i: integer;
    passed: boolean;
    words: array[1..7] of integer;
    bytes: clcrcdata;

#ifdef CRISP_PASCAL_ONLY
#include "crc16.p.inc"
#else
{ Use the ACK foreign routine declarations. }
#include "crc16-external.p.inc"
#endif

procedure expect(wantHi, wantLo, wantStatus: integer);
begin
  if (hi <> wantHi) or (lo <> wantLo) or (status <> wantStatus) then
    passed := false
end;

begin
  passed := true; hi := 255; lo := 255;
  clcrcblock(hi, lo, bytes, 0, status); expect(255, 255, 0);
  for i := 1 to 4 do bytes[i] := chr(48 + i);
  clcrcblock(hi, lo, bytes, 4, status); expect(83, 73, 0);
  for i := 53 to 57 do clcrcstep(hi, lo, i, status);
  expect(41, 177, 0);
  clcrcstep(hi, lo, 256, status); expect(41, 177, 1);
  clcrcblock(hi, lo, bytes, 17, status); expect(41, 177, 1);
  clcrcblock(hi, lo, bytes, -1, status); expect(41, 177, 1);
  hi := -1;
  clcrcstep(hi, lo, 0, status); expect(-1, 177, 1);
  hi := 255; lo := 255;
  clcrcstep(hi, lo, 0, status);
  clcrcstep(hi, lo, 128, status);
  clcrcstep(hi, lo, 255, status); expect(201, 244, 0);
  hi := 255; lo := 255;
  bytes[1] := chr(0); bytes[2] := chr(128); bytes[3] := chr(255);
  clcrcblock(hi, lo, bytes, 3, status); expect(201, 244, 0);
  hi := 255; lo := 255;
  for i := 1 to 16 do bytes[i] := chr(i-1);
  clcrcblock(hi, lo, bytes, 16, status); expect(59, 55, 0);
  hi := 255; lo := 255;
  for i := 0 to 255 do clcrcstep(hi, lo, i, status);
  expect(63, 189, 0);
  for i := 1 to 7 do words[i] := 12345;
  words[2] := 255; words[4] := 255;
  clcrcblock(words[2], words[4], bytes, 16, words[6]);
  if (words[2] <> 59) or (words[4] <> 55) or (words[6] <> 0) or
     (words[1] <> 12345) or (words[3] <> 12345) or
     (words[5] <> 12345) or (words[7] <> 12345) then passed := false;
  if passed then writeln('CRC16 OK') else writeln('CRC16 FAILED')
end.
