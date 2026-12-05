(* SPDX-License-Identifier: MIT *)
MODULE check;
FROM CrispSort IMPORT Values, clsort;
FROM InOut IMPORT WriteString, WriteLn;
VAR items: Values; minimum, i: INTEGER; guard: ARRAY [0..2] OF INTEGER; ok: BOOLEAN;

PROCEDURE Probe(n, first, limit, wanted: INTEGER);
BEGIN
  guard[0] := 743; guard[1] := 211; guard[2] := 932;
  clsort(items, n, first, limit, guard[1]);
  IF (guard[0] # 743) OR (guard[1] # wanted) OR (guard[2] # 932) THEN ok := FALSE END
END Probe;
PROCEDURE Expect(i, value: INTEGER);
BEGIN IF items[i] # value THEN ok := FALSE END END Expect;

BEGIN
  ok := TRUE;
  minimum := -32767; minimum := minimum - 1;
  items[0] := 3; items[1] := -4;
  Probe(2, -1, 2, 1); Probe(2, 2, 1, 1); Probe(2, 0, 3, 1);
  Probe(-1, 0, 0, 1); Probe(17, 0, 0, 1);
  Expect(0, 3); Expect(1, -4);
  IF MAX(INTEGER) > 32767 THEN
    items[2] := MAX(INTEGER); Probe(3, 0, 2, 1);
    Expect(0, 3); Expect(1, -4); Expect(2, MAX(INTEGER))
  END;
  FOR i := 0 TO 15 DO items[i] := 15 - i END;
  Probe(16, 0, 16, 0);
  FOR i := 0 TO 15 DO Expect(i, i) END;
  (* SHARED CASES *)
  IF ok THEN WriteString('SORT OK') ELSE WriteString('SORT FAILED') END; WriteLn
END check.
