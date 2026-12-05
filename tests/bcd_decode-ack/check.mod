(* SPDX-License-Identifier: MIT *)
MODULE check;
FROM CrispBCD IMPORT clbcddecode;
FROM InOut IMPORT WriteString, WriteLn;
VAR tens, units, expected: INTEGER;
    ok: BOOLEAN;
PROCEDURE Probe(value, wanted: INTEGER);
BEGIN IF clbcddecode(value) # wanted THEN ok := FALSE END END Probe;
BEGIN
  ok := TRUE;
  (* SHARED CASES *)
  FOR tens := 0 TO 15 DO
    FOR units := 0 TO 15 DO
      expected := -1;
      IF (tens <= 9) AND (units <= 9) THEN expected := tens * 10 + units END;
      Probe(tens * 16 + units, expected)
    END
  END;
  Probe(MAX(INTEGER), -1);
  IF clbcddecode(35) * 60 + clbcddecode(89) # 1439 THEN ok := FALSE END;
  IF ok THEN WriteString('BCD OK') ELSE WriteString('BCD FAILED') END; WriteLn
END check.
