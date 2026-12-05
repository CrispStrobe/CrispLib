(* SPDX-License-Identifier: MIT *)
MODULE check;
FROM CrispSearch IMPORT Values, clsearch;
FROM InOut IMPORT WriteString, WriteLn;
VAR items: Values;
    minimum, i, p, f, s: INTEGER;
    ok: BOOLEAN;

PROCEDURE Probe(n, k, pos, found, status: INTEGER);
BEGIN
  p := 1111; f := 2222;
  clsearch(items, n, k, p, f, s);
  IF (p # pos) OR (f # found) OR (s # status) THEN ok := FALSE END
END Probe;

BEGIN
  ok := TRUE;
  minimum := -32767; minimum := minimum - 1;
  items[0] := minimum; items[1] := -7; items[2] := -7;
  items[3] := 0; items[4] := 32767;
  Probe(0, 0, 0, 0, 0); Probe(5, minimum, 0, 1, 0);
  Probe(5, -7, 1, 1, 0); Probe(5, -6, 3, 0, 0);
  Probe(5, 32767, 4, 1, 0); Probe(4, 32767, 4, 0, 0);
  Probe(-1, 0, 1111, 2222, 1); Probe(17, 0, 1111, 2222, 1);
  FOR i := 0 TO 15 DO items[i] := 3 END;
  Probe(16, 2, 0, 0, 0); Probe(16, 3, 0, 1, 0); Probe(16, 4, 16, 0, 0);
  IF MAX(INTEGER) > 32767 THEN
    Probe(1, MAX(INTEGER), 1111, 2222, 1);
    items[0] := MAX(INTEGER); Probe(1, 3, 1111, 2222, 1)
  END;
  (* COMMON SEARCH VECTORS *)
  IF ok THEN WriteString('SEARCH OK') ELSE WriteString('SEARCH FAILED') END; WriteLn
END check.
