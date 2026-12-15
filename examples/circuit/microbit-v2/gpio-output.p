{ SPDX-License-Identifier: MIT }
{ Switch the LED on P16 off and on. }
program GPIOExample(output);
label 900, 999;
procedure ClReport(status: integer); extern;
function ClGpioOutput(pin: integer): integer; extern;
function ClGpioWrite(pin, level: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
begin
  if ClGpioOutput(16) <> 0 then goto 900;
  if ClGpioWrite(16, 1) <> 0 then goto 900;
  if ClDelayMs(80) <> 0 then goto 900;
  if ClGpioWrite(16, 0) <> 0 then goto 900;
  if ClDelayMs(80) <> 0 then goto 900;
  if ClGpioWrite(16, 1) <> 0 then goto 900;
  ClReport(0);
  goto 999;
900: ClReport(1);
999:
end.
