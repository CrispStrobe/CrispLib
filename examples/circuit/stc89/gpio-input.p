{ SPDX-License-Identifier: MIT }
{ Read an active-low button on P1.0. }
program GPIOExample(output);
label 900, 999;
function ClGpioInputPullup(pin: integer): integer; extern;
function ClGpioRead(pin: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
begin
  if ClGpioInputPullup(0) <> 0 then goto 900;
  writeln('PRESS');
  while ClGpioRead(0) <> 0 do
    if ClDelayMs(4) <> 0 then goto 900;
  writeln('PRESSED');
  writeln('RELEASE');
  while ClGpioRead(0) <> 1 do
    if ClDelayMs(4) <> 0 then goto 900;
  writeln('RELEASED');
  writeln('GPIO OK');
  goto 999;
900: writeln('GPIO ERROR');
999:
end.
