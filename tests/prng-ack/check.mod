(* SPDX-License-Identifier: MIT *)
MODULE check;
FROM CrispPRNG IMPORT clprngnext;
FROM InOut IMPORT WriteString, WriteLn;
VAR ok: BOOLEAN; state: INTEGER;
PROCEDURE Probe(seed, expected: INTEGER);
BEGIN IF clprngnext(seed) # expected THEN ok := FALSE END END Probe;
BEGIN
  ok := TRUE;
  (* SHARED CASES *)
  Probe(MAX(INTEGER), 0);
  IF MAX(INTEGER) > 32767 THEN state := 32767; Probe(state + state + 3, 0) END;
  state := -32767; Probe(state - 1, 0);
  state := clprngnext(1);
  IF clprngnext(state) # 29241 THEN ok := FALSE END;
  Probe(1, 171);
  IF ok THEN WriteString('PRNG OK') ELSE WriteString('PRNG FAILED') END; WriteLn
END check.
