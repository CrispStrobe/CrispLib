(* SPDX-License-Identifier: MIT *)
MODULE check;
FROM CrispHex IMPORT Block, clhexdecode;
FROM InOut IMPORT WriteString, WriteLn;
VAR src, dst, wanted: Block;
    written, status: INTEGER;
    ok: BOOLEAN;

PROCEDURE Probe(length, capacity, wantstatus, count: INTEGER);
VAR i: INTEGER;
BEGIN
  FOR i := 0 TO 15 DO dst[i] := CHR(210) END;
  written := 99; status := 99;
  clhexdecode(src, length, dst, capacity, written, status);
  IF (status # wantstatus) OR (written # count) THEN ok := FALSE END;
  FOR i := 0 TO 15 DO
    IF i < count THEN IF dst[i] # wanted[i] THEN ok := FALSE END
    ELSE IF ORD(dst[i]) # 210 THEN ok := FALSE END END
  END
END Probe;

BEGIN
  ok := TRUE;
  Probe(-1, 0, 1, 0); Probe(17, 0, 1, 0);
  Probe(0, -1, 1, 0); Probe(0, 17, 1, 0);
  src[0] := 'A'; src[1] := '0'; src[2] := '0'; src[3] := 'f';
  clhexdecode(src, 4, src, 2, written, status);
  IF (status # 0) OR (written # 2) OR (ORD(src[0]) # 160) OR (ORD(src[1]) # 15)
     OR (src[2] # '0') OR (src[3] # 'f') THEN ok := FALSE END;
  (* SHARED CASES *)
  IF ok THEN WriteString('HEX OK') ELSE WriteString('HEX FAILED') END; WriteLn
END check.
