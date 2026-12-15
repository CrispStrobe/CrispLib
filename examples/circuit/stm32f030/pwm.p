{ SPDX-License-Identifier: MIT }
{ Compare 25% and 75% duty on the GP13 LED. }
program GPIOExample(output);
label 900, 999;
procedure ClReport(status: integer); extern;
function ClGpioOutput(pin: integer): integer; extern;
function ClLedPulse(pin, duty, period, cycles: integer): integer; extern;
begin
  if ClGpioOutput(7) <> 0 then goto 900;
  if ClLedPulse(7, 25, 80, 2) <> 0 then goto 900;
  if ClLedPulse(7, 75, 80, 2) <> 0 then goto 900;
  ClReport(0);
  goto 999;
900: ClReport(1);
999:
end.
