(* SPDX-License-Identifier: MIT *)
MODULE check;
FROM CrispCRC8 IMPORT clcrc8;
FROM InOut IMPORT WriteString, WriteLn;
VAR ok: BOOLEAN; i, state: INTEGER;
PROCEDURE Probe(a, b, expected: INTEGER);
BEGIN IF clcrc8(a,b) # expected THEN ok := FALSE END END Probe;
BEGIN
  ok := TRUE;
  (* SHARED CASES *)
  state := 0;
  FOR i := 49 TO 57 DO state := clcrc8(state, i) END;
  IF ok AND (state = 244) THEN WriteString('CRC8 OK') ELSE WriteString('CRC8 FAILED') END;
  WriteLn
END check.
