(* SPDX-License-Identifier: MIT *)
MODULE check;
FROM CrispPop16 IMPORT clpopcount16;
FROM InOut IMPORT WriteString, WriteLn;
VAR ok: BOOLEAN;
PROCEDURE Probe(a, b, expected: INTEGER);
BEGIN IF clpopcount16(a, b) # expected THEN ok := FALSE END END Probe;
BEGIN
  ok := TRUE;
  (* SHARED CASES *)
  IF MAX(INTEGER) > 255 THEN Probe(MAX(INTEGER), 1, -1) END;
  IF ok THEN WriteString('POP16 OK') ELSE WriteString('POP16 FAILED') END; WriteLn
END check.
