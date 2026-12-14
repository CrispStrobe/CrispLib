{ SPDX-License-Identifier: MIT }
program Peripheral;
label 900;
procedure clreport(status: integer); extern;
function ClRtcSetSecond(a, b, c: integer): integer; extern;
function ClRtcReadClock(a, b: integer): integer; extern;
function ClRtcSecond: integer; extern;
begin
  if ClRtcSetSecond(0, 1, 60) <> -1 then goto 900;
  if ClRtcSetSecond(0, 1, 12) <> 0 then goto 900;
  if ClRtcReadClock(0, 1) <> 0 then goto 900;
  if ClRtcSecond <> 12 then goto 900;
  clreport(0);
900: clreport(1)
end.
