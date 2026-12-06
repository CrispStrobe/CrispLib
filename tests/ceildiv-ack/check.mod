(* SPDX-License-Identifier: MIT *)
MODULE check;
FROM CrispCeilDiv IMPORT clceildiv;
FROM InOut IMPORT WriteString, WriteLn;
VAR ok: BOOLEAN;
PROCEDURE Probe(a, b, expected: INTEGER);
BEGIN IF clceildiv(a, b) # expected THEN ok := FALSE END END Probe;
BEGIN
  ok := TRUE;
  (* SHARED CASES *)
  Probe(clceildiv(32767,128),16,16);
  IF MAX(INTEGER) > 32767 THEN Probe(MAX(INTEGER), 1, -1); Probe(0, MAX(INTEGER), -1) END;
  IF ok THEN WriteString('CEILDIV OK') ELSE WriteString('CEILDIV FAILED') END; WriteLn
END check.
