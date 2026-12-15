{ SPDX-License-Identifier: MIT }
{ Compare 25% and 75% duty on the PB3 LED. }
program GPIOExample(output);
label 900, 999;
function crisp_w65c22_circuit_init: integer; extern;
function ClGpioOutput(pin: integer): integer; extern;
function ClLedPulse(pin, duty, period, cycles: integer): integer; extern;
begin
  if crisp_w65c22_circuit_init <> 0 then goto 900;
  if ClGpioOutput(11) <> 0 then goto 900;
  if ClLedPulse(11, 25, 80, 2) <> 0 then goto 900;
  if ClLedPulse(11, 75, 80, 2) <> 0 then goto 900;
  writeln('GPIO OK');
  goto 999;
900: writeln('GPIO ERROR');
999:
end.
