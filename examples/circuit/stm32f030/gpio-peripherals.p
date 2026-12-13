{ SPDX-License-Identifier: MIT }
program Peripherals(output);
label 900;
var reading: integer;
procedure ClReport(status: integer); extern;
function ClShift595Write(a, b, c, d: integer): integer; extern;
function ClDelayMs(a: integer): integer; extern;
function ClShift165Read(a, b, c: integer): integer; extern;
function ClSegment595Digit(a, b, c, d: integer): integer; extern;
function ClSegment595Clear(a, b, c: integer): integer; extern;
function ClAdcSelect(a, b, c, d: integer): integer; extern;
function ClTmp36Millivolts(a, b: integer): integer; extern;
begin
  if ClShift595Write(0, 2, 1, 165) <> 0 then goto 900;
  if ClShift595Write(0, 2, 1, 256) <> -1 then goto 900;
  if ClDelayMs(100) <> 0 then goto 900;
  if ClShift165Read(7, 2, 5) <> 165 then goto 900;
  if ClSegment595Digit(0, 2, 1, 10) <> 0 then goto 900;
  if ClDelayMs(100) <> 0 then goto 900;
  if ClSegment595Clear(0, 2, 1) <> 0 then goto 900;
  if ClAdcSelect(2, 3, 6, 4) <> 0 then goto 900;
  if ClTmp36Millivolts(0, 0) <> -1 then goto 900;
  reading := ClTmp36Millivolts(0, 3300);
  if (reading < 748) or (reading > 751) then goto 900;
  if ClDelayMs(100) <> 0 then goto 900;
  reading := ClTmp36Millivolts(0, 3300);
  if reading = 400 then ClReport(2);
  if reading = 748 then ClReport(0);
  if reading = 751 then ClReport(0);
900: ClReport(1)
end.
