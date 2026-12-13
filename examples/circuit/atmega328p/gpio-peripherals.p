{ SPDX-License-Identifier: MIT }
program Peripherals(output);
label 900, 999;
var key, voltage: integer;
procedure BusOk; extern;
procedure BusError; extern;
procedure LiveOk; extern;
function ClShift595Write(a, b, c, d: integer): integer; extern;
function ClShift165Read(a, b, c: integer): integer; extern;
function ClSegment595Digit(a, b, c, d: integer): integer; extern;
function ClSegment595Clear(a, b, c: integer): integer; extern;
function ClKeypad4Scan(a, b: integer): integer; extern;
function ClAdcSelect(a, b, c, d: integer): integer; extern;
function ClTmp36Millivolts(a, b: integer): integer; extern;
function ClDelayMs(a: integer): integer; extern;
begin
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
  if ClTmp36Millivolts(0, 5000) <> 747 then goto 900;
  if ClDelayMs(100) <> 0 then goto 900;
  key := ClKeypad4Scan(2, 14);
  voltage := ClTmp36Millivolts(0, 5000);
  if (key <> 0) and (key <> 10) then goto 900;
  if (voltage <> 400) and (voltage <> 747) then goto 900;
  if (key = 0) and (voltage = 400) then LiveOk;
  BusOk;
  goto 999;
900: BusError;
999:
end.
