(* SPDX-License-Identifier: MIT *)
MODULE check;
FROM CrispJSON IMPORT Text, cljsontokens;
FROM InOut IMPORT WriteString, WriteLn;
VAR src: Text; ok: BOOLEAN;
PROCEDURE Probe(n, capacity, expected: INTEGER);
VAR result: INTEGER;
BEGIN
  result := 99;
  cljsontokens(src, n, capacity, result);
  IF result # expected THEN ok := FALSE END
END Probe;
BEGIN
  ok := TRUE;
  Probe(-1, 0, -4); Probe(128, 0, -4);
  (* SHARED CASES *)
  IF ok THEN WriteString('JSON OK') ELSE WriteString('JSON FAILED') END; WriteLn
END check.
