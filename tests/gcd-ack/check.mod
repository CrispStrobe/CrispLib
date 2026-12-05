(* SPDX-License-Identifier: MIT *)
MODULE check;
FROM CrispGCD IMPORT clgcd;
FROM InOut IMPORT WriteString, WriteLn;
VAR ok: BOOLEAN;
PROCEDURE Probe(a, b, expected: INTEGER);
BEGIN IF clgcd(a, b) # expected THEN ok := FALSE END END Probe;
BEGIN
  ok := TRUE;
  (* SHARED CASES *)
  IF MAX(INTEGER) > 32767 THEN Probe(MAX(INTEGER), 1, -1) END;
  IF ok THEN WriteString('GCD OK') ELSE WriteString('GCD FAILED') END; WriteLn
END check.
