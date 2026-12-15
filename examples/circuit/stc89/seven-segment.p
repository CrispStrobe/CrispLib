{ SPDX-License-Identifier: MIT }
{ Show hexadecimal A, clear the digit, then restore A. }
program Peripheral(output);
label 900, 999;
var status: integer;
function ClSegment595Digit(a, b, c, d: integer): integer; extern;
function ClDelayMs(a: integer): integer; extern;
function ClSegment595Clear(a, b, c: integer): integer; extern;
begin
  status := ClSegment595Digit(0, 2, 1, 10);
  if status <> 0 then goto 900;
  status := ClSegment595Digit(0, 2, 1, 16);
  if status <> -1 then goto 900;
  status := ClDelayMs(100);
  if status <> 0 then goto 900;
  status := ClSegment595Clear(0, 2, 1);
  if status <> 0 then goto 900;
  status := ClSegment595Digit(0, 2, 1, 10);
  if status <> 0 then goto 900;
  writeln('BUS OK');
  goto 999;
900: writeln('BUS ERROR');
999:
end.
