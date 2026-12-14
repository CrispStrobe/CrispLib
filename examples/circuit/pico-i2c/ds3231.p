{ SPDX-License-Identifier: MIT }
program Peripheral(output);
label 900;
function crisp_rp2040_i2c_circuit_init(scl, sda: integer): integer; extern;
procedure clreport(status: integer); extern;
function ClRtcSetSecond(a, b, c: integer): integer; extern;
function ClRtcReadClock(a, b: integer): integer; extern;
function ClRtcSecond: integer; extern;
begin
  if crisp_rp2040_i2c_circuit_init(5, 4) <> 0 then goto 900;
  if ClRtcSetSecond(5, 4, 60) <> -1 then goto 900;
  if ClRtcSetSecond(5, 4, 12) <> 0 then goto 900;
  if ClRtcReadClock(5, 4) <> 0 then goto 900;
  if ClRtcSecond <> 12 then goto 900;
  clreport(0);
900: clreport(1)
end.
