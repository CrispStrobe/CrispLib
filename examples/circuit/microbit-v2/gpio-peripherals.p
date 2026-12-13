{ SPDX-License-Identifier: MIT }
program Peripherals(output);
label 900, 910;
var reading, status: integer;
procedure ClReport(status: integer); extern;
function ClShift595Write(a, b, c, d: integer): integer; extern;
function ClDelayMs(a: integer): integer; extern;
function ClShift165Read(a, b, c: integer): integer; extern;
function ClSegment595Digit(a, b, c, d: integer): integer; extern;
function ClSegment595Clear(a, b, c: integer): integer; extern;
function ClAdcSelect(a, b, c, d: integer): integer; extern;
function ClTmp36Millivolts(a, b: integer): integer; extern;
begin
  if ClShift595Write(0, 13, 1, 165) <> 0 then goto 900;
  if ClShift595Write(0, 13, 1, 256) <> -1 then goto 900;
  if ClDelayMs(100) <> 0 then goto 900;
  if ClShift165Read(2, 13, 8) <> 165 then goto 900;
  if ClSegment595Digit(0, 13, 1, 10) <> 0 then goto 900;
  if ClDelayMs(100) <> 0 then goto 900;
  if ClSegment595Clear(0, 13, 1) <> 0 then goto 900;
  if ClAdcSelect(13, 15, 16, 14) <> 0 then goto 900;
  if ClTmp36Millivolts(0, 0) <> -1 then goto 900;
  reading := ClTmp36Millivolts(0, 3300);
  if (reading < 748) or (reading > 751) then goto 900;
  if ClDelayMs(100) <> 0 then goto 900;
  reading := ClTmp36Millivolts(0, 3300);
  if reading = 400 then status := 2
  else if (reading >= 748) and (reading <= 751) then status := 0
  else goto 900;
  goto 910;
900: status := 1;
910: ClReport(status)
end.
