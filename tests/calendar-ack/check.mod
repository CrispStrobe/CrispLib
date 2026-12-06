(* SPDX-License-Identifier: MIT *)
MODULE check;
FROM CrispCalendar IMPORT clmonthdays, cldatevalid;
FROM InOut IMPORT WriteString, WriteLn;
VAR ok: BOOLEAN;
PROCEDURE Probe(year, month, expected: INTEGER);
BEGIN IF clmonthdays(year, month) # expected THEN ok := FALSE END END Probe;
PROCEDURE DateProbe(year, month, day, expected: INTEGER);
BEGIN IF cldatevalid(year, month, day) # expected THEN ok := FALSE END END DateProbe;
BEGIN
  ok := TRUE;
  (* SHARED CASES *)
  Probe(MAX(INTEGER), 1, 0);
  DateProbe(2000, 2, MAX(INTEGER), 0);
  DateProbe(1900, 2, clmonthdays(2000, 2), 0);
  IF ok THEN WriteString('CALENDAR OK') ELSE WriteString('CALENDAR FAILED') END; WriteLn
END check.
