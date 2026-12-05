(* SPDX-License-Identifier: MIT *)
MODULE check;
FROM CrispCRC IMPORT Block, clcrcstep, clcrcblock;
FROM InOut IMPORT WriteString, WriteLn;
VAR hi, lo, status, i: INTEGER;
    j: CARDINAL;
    bytes: Block;
    passed: BOOLEAN;

PROCEDURE Expect(wantHi, wantLo, wantStatus: INTEGER);
BEGIN
  IF (hi # wantHi) OR (lo # wantLo) OR (status # wantStatus) THEN
    passed := FALSE
  END
END Expect;

BEGIN
  passed := TRUE; hi := 255; lo := 255;
  clcrcblock(hi, lo, bytes, 0, status); Expect(255, 255, 0);
  FOR j := 0 TO 3 DO bytes[j] := CHR(49 + j) END;
  clcrcblock(hi, lo, bytes, 4, status); Expect(83, 73, 0);
  FOR i := 53 TO 57 DO clcrcstep(hi, lo, i, status) END;
  Expect(41, 177, 0);
  clcrcstep(hi, lo, -1, status); Expect(41, 177, 1);
  clcrcblock(hi, lo, bytes, 17, status); Expect(41, 177, 1);
  clcrcblock(hi, lo, bytes, -1, status); Expect(41, 177, 1);
  hi := 255; lo := 256;
  clcrcstep(hi, lo, 0, status); Expect(255, 256, 1);
  hi := 255; lo := 255;
  bytes[0] := 0C; bytes[1] := 200C; bytes[2] := 377C;
  clcrcblock(hi, lo, bytes, 3, status); Expect(201, 244, 0);
  hi := 255; lo := 255;
  FOR i := 0 TO 255 DO clcrcstep(hi, lo, i, status) END;
  Expect(63, 189, 0);
  IF passed THEN WriteString('CRC16 OK') ELSE WriteString('CRC16 FAILED') END;
  WriteLn
END check.
