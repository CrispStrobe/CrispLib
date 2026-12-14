{ SPDX-License-Identifier: MIT }
program Peripheral;
label 900, 999;
procedure I2cOk; extern;
procedure I2cError; extern;
function ClRtcSetSecond(a, b, c: integer): integer; extern;
function ClRtcReadClock(a, b: integer): integer; extern;
function ClRtcSecond: integer; extern;
begin
  if ClRtcSetSecond(0, 1, 60) <> -1 then goto 900;
  if ClRtcSetSecond(0, 1, 12) <> 0 then goto 900;
  if ClRtcReadClock(0, 1) <> 0 then goto 900;
  if ClRtcSecond <> 12 then goto 900;
  I2cOk;
  goto 999;
900: I2cError;
999:
end.
