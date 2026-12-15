{ SPDX-License-Identifier: MIT }
{ Read an active-low button on PB5. }
program GPIOExample(output);
label 900, 999;
function crisp_w65c22_circuit_init: integer; extern;
function ClGpioInput(pin: integer): integer; extern;
function ClGpioRead(pin: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
begin
  if crisp_w65c22_circuit_init <> 0 then goto 900;
  if ClGpioInput(13) <> 0 then goto 900;
  writeln('PRESS');
  while ClGpioRead(13) <> 0 do
    if ClDelayMs(4) <> 0 then goto 900;
  writeln('PRESSED');
  writeln('RELEASE');
  while ClGpioRead(13) <> 1 do
    if ClDelayMs(4) <> 0 then goto 900;
  writeln('RELEASED');
  writeln('GPIO OK');
  goto 999;
900: writeln('GPIO ERROR');
999:
end.
