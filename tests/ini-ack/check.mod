(* SPDX-License-Identifier: MIT *)
MODULE check;
FROM CrispINI IMPORT Request, clinifield;
FROM InOut IMPORT WriteString, WriteLn;
VAR src: Request; ok: BOOLEAN;
PROCEDURE Probe(n, capacity, field, expected: INTEGER);
VAR result: INTEGER;
BEGIN
  result := 99;
  clinifield(src, n, capacity, field, result);
  IF result # expected THEN ok := FALSE END
END Probe;
BEGIN
  ok := TRUE;
  Probe(-1, 0, -1, -4);
  (* SHARED CASES *)
  IF ok THEN WriteString('INI OK') ELSE WriteString('INI FAILED') END; WriteLn
END check.
