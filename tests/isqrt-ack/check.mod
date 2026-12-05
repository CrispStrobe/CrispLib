(* SPDX-License-Identifier: MIT *)
MODULE check;
FROM CrispISqrt IMPORT clisqrt;
FROM InOut IMPORT WriteString, WriteLn;
VAR ok: BOOLEAN;
PROCEDURE Probe(value, expected: INTEGER);
BEGIN IF clisqrt(value) # expected THEN ok := FALSE END END Probe;
BEGIN
  ok := TRUE;
  (* SHARED CASES *)
  IF MAX(INTEGER) > 32767 THEN Probe(MAX(INTEGER), -1) END;
  IF ok THEN WriteString('ISQRT OK') ELSE WriteString('ISQRT FAILED') END;
  WriteLn
END check.
