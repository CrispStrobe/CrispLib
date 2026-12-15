{ SPDX-License-Identifier: MIT }
{ Switch the LED on P1.7 off and on. }
program GPIOExample(output);
label 900, 999;
function ClGpioOutput(pin: integer): integer; extern;
function ClGpioWrite(pin, level: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
begin
  if ClGpioOutput(7) <> 0 then goto 900;
  if ClGpioWrite(7, 1) <> 0 then goto 900;
  if ClDelayMs(80) <> 0 then goto 900;
  if ClGpioWrite(7, 0) <> 0 then goto 900;
  if ClDelayMs(80) <> 0 then goto 900;
  if ClGpioWrite(7, 1) <> 0 then goto 900;
  writeln('GPIO OK');
  goto 999;
900: writeln('GPIO ERROR');
999:
end.
