{ SPDX-License-Identifier: MIT }
program Peripheral(output);
label 900, 910;
function ClRtcSetSecond(a, b, c: integer): integer; extern;
function ClRtcReadClock(a, b: integer): integer; extern;
function ClRtcSecond: integer; extern;
begin
  if ClRtcSetSecond(6, 7, 60) <> -1 then goto 900;
  if ClRtcSetSecond(6, 7, 12) <> 0 then goto 900;
  if ClRtcReadClock(6, 7) <> 0 then goto 900;
  if ClRtcSecond <> 12 then goto 900;
  writeln('BUS OK'); goto 910;
900: writeln('BUS ERROR');
910:
end.
