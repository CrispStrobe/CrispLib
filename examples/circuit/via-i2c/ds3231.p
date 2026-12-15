{ SPDX-License-Identifier: MIT }
program Peripheral;
label 900, 999;
procedure via_report(code: integer); extern;
function crisp_w65c22_i2c_circuit_init: integer; extern;
function ClRtcSetSecond(a, b, c: integer): integer; extern;
function ClRtcReadClock(a, b: integer): integer; extern;
function ClRtcSecond: integer; extern;
begin
  if crisp_w65c22_i2c_circuit_init <> 0 then goto 900;
  if ClRtcSetSecond(14, 15, 60) <> -1 then goto 900;
  if ClRtcSetSecond(14, 15, 12) <> 0 then goto 900;
  if ClRtcReadClock(14, 15) <> 0 then goto 900;
  if ClRtcSecond <> 12 then goto 900;
  via_report(0);
  goto 999;
900: via_report(3);
999:
end.
