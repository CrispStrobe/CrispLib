{ SPDX-License-Identifier: MIT }
program Peripherals(output);
label 900, 999;
var key, voltage: integer;
function crisp_rp2040_circuit_init: integer; extern;
function ClShift595Write(a, b, c, d: integer): integer; extern;
function ClShift165Read(a, b, c: integer): integer; extern;
function ClSegment595Digit(a, b, c, d: integer): integer; extern;
function ClSegment595Clear(a, b, c: integer): integer; extern;
function ClKeypad4Scan(a, b: integer): integer; extern;
function ClAdcSelect(a, b, c, d: integer): integer; extern;
function ClTmp36Millivolts(a, b: integer): integer; extern;
function ClDelayMs(a: integer): integer; extern;
begin
  if crisp_rp2040_circuit_init <> 0 then goto 900;
  if ClShift595Write(6, 7, 8, 165) <> 0 then goto 900;
  if ClDelayMs(100) <> 0 then goto 900;
  if ClShift595Write(6, 7, 8, 256) <> -1 then goto 900;
  if ClShift165Read(18, 7, 10) <> 165 then goto 900;
  if ClSegment595Digit(6, 7, 8, 10) <> 0 then goto 900;
  if ClDelayMs(100) <> 0 then goto 900;
  if ClSegment595Clear(6, 7, 8) <> 0 then goto 900;
  if ClKeypad4Scan(2, 14) <> 10 then goto 900;
  if ClKeypad4Scan(2, 4) <> -1 then goto 900;
  if ClAdcSelect(13, 11, 9, 12) <> 0 then goto 900;
  voltage := ClTmp36Millivolts(0, 3300);
  if (voltage < 748) or (voltage > 751) then goto 900;
  if ClDelayMs(100) <> 0 then goto 900;
  key := ClKeypad4Scan(2, 14);
  voltage := ClTmp36Millivolts(0, 3300);
  if (key <> 0) and (key <> 10) then goto 900;
  if (voltage <> 400) and ((voltage < 748) or (voltage > 751)) then goto 900;
  if (key = 0) and (voltage = 400) then writeln('LIVE OK');
  writeln('BUS OK');
  goto 999;
900: writeln('BUS ERROR');
999:
end.
