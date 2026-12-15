{ SPDX-License-Identifier: MIT }
{ Show hexadecimal A, clear the digit, then restore A. }
program Peripheral(output);
label 900, 999;
var status: integer;
procedure ClReport(status: integer); extern;
function ClSegment595Digit(a, b, c, d: integer): integer; extern;
function ClDelayMs(a: integer): integer; extern;
function ClSegment595Clear(a, b, c: integer): integer; extern;
begin
  status := ClSegment595Digit(0, 13, 1, 10);
  if status <> 0 then goto 900;
  status := ClSegment595Digit(0, 13, 1, 16);
  if status <> -1 then goto 900;
  status := ClDelayMs(100);
  if status <> 0 then goto 900;
  status := ClSegment595Clear(0, 13, 1);
  if status <> 0 then goto 900;
  status := ClSegment595Digit(0, 13, 1, 10);
  if status <> 0 then goto 900;
  ClReport(0);
  goto 999;
900: ClReport(1);
999:
end.
