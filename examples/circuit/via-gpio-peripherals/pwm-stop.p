{ SPDX-License-Identifier: MIT }
{ Run three PWM cycles and check the LED stays off afterwards. }
program GPIOExample(output);
label 900, 999;
function crisp_w65c22_circuit_init: integer; extern;
function ClGpioOutput(pin: integer): integer; extern;
function ClLedPulse(pin, duty, period, cycles: integer): integer; extern;
function ClGpioRead(pin: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
begin
  if crisp_w65c22_circuit_init <> 0 then goto 900;
  if ClGpioOutput(11) <> 0 then goto 900;
  if ClLedPulse(11, 50, 80, 3) <> 0 then goto 900;
  if ClGpioRead(11) <> 0 then goto 900;
  if ClDelayMs(80) <> 0 then goto 900;
  if ClGpioRead(11) <> 0 then goto 900;
  writeln('GPIO OK');
  goto 999;
900: writeln('GPIO ERROR');
999:
end.
