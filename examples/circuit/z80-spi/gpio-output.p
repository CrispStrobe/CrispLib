{ SPDX-License-Identifier: MIT }
{ Switch the LED on latch Q0 off and on. }
program GPIOExample;
label 900, 999;
procedure ClGpioReport(phase: integer); extern;
function ClGpioOutput(pin: integer): integer; extern;
function ClGpioWrite(pin, level: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
begin
  if ClGpioOutput(8) <> 0 then goto 900;
  if ClGpioWrite(8, 1) <> 0 then goto 900;
  if ClDelayMs(80) <> 0 then goto 900;
  if ClGpioWrite(8, 0) <> 0 then goto 900;
  if ClDelayMs(80) <> 0 then goto 900;
  if ClGpioWrite(8, 1) <> 0 then goto 900;
  ClGpioReport(0);
  goto 999;
900: ClGpioReport(1);
999:
end.
