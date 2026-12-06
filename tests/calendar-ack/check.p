#
{ SPDX-License-Identifier: MIT }
program calendar(output);
var ok: boolean;
#ifdef CRISP_PASCAL_ONLY
#include "calendar.p.inc"
#else
{ Integer result from the linked C provider. }
#include "calendar-external.p.inc"
#endif
procedure Probe(year, month, expected: integer);
begin
  if clmonthdays(year, month) <> expected then ok := false
end;
procedure DateProbe(year, month, day, expected: integer);
begin
  if cldatevalid(year, month, day) <> expected then ok := false
end;
begin
  ok := true;
  { SHARED CASES }
  Probe(maxint, 2, 0);
  DateProbe(2000, 2, maxint, 0);
  DateProbe(1900, 2, clmonthdays(2000, 2), 0);
  if ok then writeln('CALENDAR OK') else writeln('CALENDAR FAILED')
end.
