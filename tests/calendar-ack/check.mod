(* SPDX-License-Identifier: MIT *)
MODULE check;
FROM CrispCalendar IMPORT clmonthdays;
FROM InOut IMPORT WriteString, WriteLn;
VAR ok: BOOLEAN;
PROCEDURE Probe(year, month, expected: INTEGER);
BEGIN IF clmonthdays(year, month) # expected THEN ok := FALSE END END Probe;
BEGIN
  ok := TRUE;
  (* SHARED CASES *)
  Probe(MAX(INTEGER), 1, 0);
  IF ok THEN WriteString('CALENDAR OK') ELSE WriteString('CALENDAR FAILED') END; WriteLn
END check.
