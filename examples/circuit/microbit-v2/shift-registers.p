{ SPDX-License-Identifier: MIT }
program Peripherals(output);
label 900, 910;
function ClShift595Write(a, b, c, d: integer): integer; extern;
function ClDelayMs(a: integer): integer; extern;
function ClShift165Read(a, b, c: integer): integer; extern;
function ClSegment595Digit(a, b, c, d: integer): integer; extern;
function ClSegment595Clear(a, b, c: integer): integer; extern;
procedure ClReport(status: integer); extern;
begin
  if ClShift595Write(0, 13, 1, 165) <> 0 then goto 900;
  if ClDelayMs(100) <> 0 then goto 900;
  if ClShift165Read(2, 13, 8) <> 165 then goto 900;
  if ClSegment595Digit(0, 13, 1, 10) <> 0 then goto 900;
  if ClDelayMs(100) <> 0 then goto 900;
  if ClSegment595Clear(0, 13, 1) <> 0 then goto 900;
  ClReport(0); goto 910;
900: ClReport(1);
910:
end.
