{ SPDX-License-Identifier: MIT }
{ Read an active-low button on PA2. }
program GPIOExample(output);
label 900, 999;
procedure ClReport(status: integer); extern;
procedure ClStep(phase: integer); extern;
function ClGpioInputPullup(pin: integer): integer; extern;
function ClGpioRead(pin: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
begin
  if ClGpioInputPullup(2) <> 0 then goto 900;
  ClStep(1);
  while ClGpioRead(2) <> 0 do
    if ClDelayMs(4) <> 0 then goto 900;
  ClStep(6);
  ClStep(2);
  while ClGpioRead(2) <> 1 do
    if ClDelayMs(4) <> 0 then goto 900;
  ClStep(7);
  ClReport(0);
  goto 999;
900: ClReport(1);
999:
end.
