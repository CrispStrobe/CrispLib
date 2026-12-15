{ SPDX-License-Identifier: MIT }
{ Run three PWM cycles and check the LED stays off afterwards. }
program GPIOExample;
label 900, 999;
procedure ClGpioReport(phase: integer); extern;
function ClGpioOutput(pin: integer): integer; extern;
function ClLedPulse(pin, duty, period, cycles: integer): integer; extern;
function ClGpioRead(pin: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
begin
  if ClGpioOutput(8) <> 0 then goto 900;
  if ClLedPulse(8, 50, 80, 3) <> 0 then goto 900;
  if ClGpioRead(8) <> 0 then goto 900;
  if ClDelayMs(80) <> 0 then goto 900;
  if ClGpioRead(8) <> 0 then goto 900;
  ClGpioReport(0);
  goto 999;
900: ClGpioReport(1);
999:
end.
