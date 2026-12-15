{ SPDX-License-Identifier: MIT }
{ Compare 25% and 75% duty on the latch Q0 LED. }
program GPIOExample;
label 900, 999;
procedure ClGpioReport(phase: integer); extern;
function ClGpioOutput(pin: integer): integer; extern;
function ClLedPulse(pin, duty, period, cycles: integer): integer; extern;
begin
  if ClGpioOutput(8) <> 0 then goto 900;
  if ClLedPulse(8, 25, 80, 2) <> 0 then goto 900;
  if ClLedPulse(8, 75, 80, 2) <> 0 then goto 900;
  ClGpioReport(0);
  goto 999;
900: ClGpioReport(1);
999:
end.
