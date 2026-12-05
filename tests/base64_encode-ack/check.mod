(* SPDX-License-Identifier: MIT *)
MODULE check;
FROM CrispB64Enc IMPORT Block, clb64encode;
FROM InOut IMPORT WriteString, WriteLn;
VAR src, dst, wanted: Block;
    written, status: INTEGER;
    ok: BOOLEAN;

PROCEDURE Probe(length, capacity, wantstatus, count: INTEGER);
VAR i: INTEGER;
BEGIN
  FOR i := 0 TO 15 DO dst[i] := CHR(210) END;
  written := 99; status := 99;
  clb64encode(src, length, dst, capacity, written, status);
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
  src[0] := CHR(0); src[1] := CHR(255); src[2] := CHR(128); src[3] := '!';
  clb64encode(src, 4, src, 8, written, status);
  IF (status # 0) OR (written # 8) OR (src[0] # 'A') OR (src[1] # 'P') OR
     (src[2] # '+') OR (src[3] # 'A') OR (src[4] # 'I') OR (src[5] # 'Q') OR
     (src[6] # '=') OR (src[7] # '=') THEN ok := FALSE END;
  (* SHARED CASES *)
  IF ok THEN WriteString('BASE64 ENCODE OK') ELSE WriteString('BASE64 ENCODE FAILED') END; WriteLn
END check.
