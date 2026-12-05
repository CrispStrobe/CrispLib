(* SPDX-License-Identifier: MIT *)
MODULE check;
FROM CrispQ8 IMPORT clq8mul;
FROM InOut IMPORT WriteString, WriteLn;
VAR ok: BOOLEAN; x, floor16: INTEGER;
PROCEDURE Probe(a, b, expected: INTEGER);
BEGIN IF clq8mul(a,b) # expected THEN ok := FALSE END END Probe;
BEGIN
  ok := TRUE;
  floor16 := -32767; floor16 := floor16 - 1;
  (* SHARED CASES *)
  IF MAX(INTEGER) > 32767 THEN
    x := 32767; x := x + 2; Probe(x,256,0); Probe(256,-x,0)
  END;
  IF ok THEN WriteString('Q8 OK') ELSE WriteString('Q8 FAILED') END; WriteLn
END check.
