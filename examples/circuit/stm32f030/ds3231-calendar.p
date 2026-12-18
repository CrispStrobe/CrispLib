{ SPDX-License-Identifier: MIT }
program Calendar;
label 900;
procedure clreport(status: integer); extern;
function ClRtcSetDateTime(year, month, day, hour, minute, second: integer): integer; extern;
function ClRtcReadClock(scl, sda: integer): integer; extern;
function ClRtcYear: integer; extern;
function ClRtcMonth: integer; extern;
function ClRtcDay: integer; extern;
function ClRtcWeekday: integer; extern;
function ClRtcHour: integer; extern;
function ClRtcMinute: integer; extern;
function ClRtcSecond: integer; extern;
begin
  { Set 29 February at 23:58:59, then read the fixed PA0/PA1 bus. }
  if ClRtcSetDateTime(2023, 2, 29, 23, 58, 59) <> -1 then goto 900;
  if ClRtcSetDateTime(2024, 2, 29, 23, 58, 59) <> 0 then goto 900;
  if ClRtcReadClock(0, 1) <> 0 then goto 900;
  if (ClRtcYear <> 24) or (ClRtcMonth <> 2) or (ClRtcDay <> 29) then goto 900;
  if (ClRtcHour <> 23) or (ClRtcMinute <> 58) or (ClRtcSecond <> 59) then goto 900;
  if ClRtcWeekday <> 5 then goto 900;
  clreport(0);
900: clreport(1)
end.
