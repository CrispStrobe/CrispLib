{ SPDX-License-Identifier: MIT }
{ Read an active-low button on input B3. }
program GPIOExample;
label 900, 999;
procedure ClGpioReport(phase: integer); extern;
function ClGpioInput(pin: integer): integer; extern;
function ClGpioRead(pin: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
begin
  if ClGpioInput(13) <> 0 then goto 900;
  ClGpioReport(2);
  while ClGpioRead(13) <> 0 do
    if ClDelayMs(4) <> 0 then goto 900;
  ClGpioReport(3);
  ClGpioReport(4);
  while ClGpioRead(13) <> 1 do
    if ClDelayMs(4) <> 0 then goto 900;
  ClGpioReport(5);
  ClGpioReport(0);
  goto 999;
900: ClGpioReport(1);
999:
end.
