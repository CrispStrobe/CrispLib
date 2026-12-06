(* SPDX-License-Identifier: MIT *)
MODULE all;
IMPORT CrispCRC, CrispSort, CrispSearch, CrispPRNG, CrispHex, CrispJSON, CrispINI, CrispQ8, CrispBase64, CrispB64Enc, CrispBCD, CrispCRC8, CrispCalendar, CrispGCD, CrispHexEnc;
FROM CrispCeilDiv IMPORT clceildiv;
FROM CrispISqrt IMPORT clisqrt;
FROM CrispPop16 IMPORT clpopcount16;
FROM InOut IMPORT WriteString, WriteLn;
VAR values: CrispSort.Values; bytes: CrispCRC.Block; text: CrispJSON.Text;
    i: CARDINAL; hi, lo, status, position, found: INTEGER;
    ok: BOOLEAN;
BEGIN
  FOR i := 0 TO 8 DO bytes[i] := CHR(49 + i) END;
  hi := 255; lo := 255;
  CrispCRC.clcrcblock(hi, lo, bytes, 9, status);
  ok := (status = 0) AND (hi = 41) AND (lo = 177);

  values[0] := 32767; values[1] := 8; values[2] := -3; values[3] := 8;
  values[4] := 0; values[5] := -32767;
  CrispSort.clsort(values, 6, 1, 5, status);
  ok := ok AND (status = 0) AND (values[0] = 32767) AND (values[1] = -3)
           AND (values[2] = 0) AND (values[3] = 8) AND (values[4] = 8)
           AND (values[5] = -32767);
  CrispSort.clsort(values, 6, 0, 6, status);
  ok := ok AND (status = 0);
  CrispSearch.clsearch(values, 6, 8, position, found, status);
  ok := ok AND (status = 0) AND (position = 3) AND (found = 1);
  ok := ok AND (CrispPRNG.clprngnext(CrispPRNG.clprngnext(values[3])) = 22045);
  ok := ok AND (CrispPRNG.clprngnext(CrispBCD.clbcddecode(18)) = 2052);
  bytes[0] := '0'; bytes[1] := '0'; bytes[2] := 'f'; bytes[3] := 'F';
  CrispHex.clhexdecode(bytes, 4, bytes, 2, position, status);
  ok := ok AND (status = 0) AND (position = 2) AND (ORD(bytes[0]) = 0) AND (ORD(bytes[1]) = 255);
  ok := ok AND (CrispPRNG.clprngnext(CrispCalendar.clmonthdays(2000, 2)) = 4959);
  ok := ok AND (CrispPRNG.clprngnext(CrispCalendar.cldatevalid(2000, 2, 29)) = 171);
  text[0] := CHR(10); text[1] := 'n'; text[2] := CHR(10);
  text[3] := 'n'; text[4] := '='; text[5] := '2';
  CrispINI.clinifield(text, 6, 1, 0, position);
  ok := ok AND (position = 50);
  text[0] := '['; text[1] := '1'; text[2] := ']';
  CrispJSON.cljsontokens(text, 3, position-48, status);
  ok := ok AND (status = 2);
  ok := ok AND (CrispGCD.clgcd(CrispPRNG.clprngnext(1), 72) = 9);
  ok := ok AND (CrispQ8.clq8mul(status, -192) = -2);
  bytes[0] := CHR(0); bytes[1] := CHR(255);
  CrispB64Enc.clb64encode(bytes, 2, bytes, 4, position, status);
  ok := ok AND (status = 0) AND (position = 4) AND (bytes[0] = 'A') AND
        (bytes[1] = 'P') AND (bytes[2] = '8') AND (bytes[3] = '=');
  CrispBase64.clb64decode(bytes, position, bytes, 2, position, status);
  ok := ok AND (status = 0) AND (position = 2);
  CrispHexEnc.clhexencode(bytes, position, bytes, 4, position, status);
  ok := ok AND (status = 0) AND (position = 4) AND (bytes[2] = 'f');
  CrispHex.clhexdecode(bytes, position, bytes, 2, position, status);
  ok := ok AND (status = 0) AND (position = 2);
  hi := 255; lo := 255;
  CrispCRC.clcrcblock(hi, lo, bytes, position, status);
  ok := ok AND (status = 0) AND (hi = 3) AND (lo = 255);
  ok := ok AND (CrispCRC8.clcrc8(CrispCRC8.clcrc8(0, ORD(bytes[0])), ORD(bytes[1])) = 243);
  ok := ok AND (clceildiv(CrispPRNG.clprngnext(1), 16) = 11);
  ok := ok AND (clisqrt(CrispPRNG.clprngnext(1)) = 13);
  ok := ok AND (clpopcount16(hi, lo) = 10);
  IF ok THEN WriteString('M2 MODULES OK') ELSE WriteString('M2 MODULES FAILED') END;
  WriteLn
END all.
