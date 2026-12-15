{ SPDX-License-Identifier: MIT }
{ Read an active-low button on GP2. }
program GPIOExample(output);
label 900, 999;
function crisp_rp2040_circuit_init: integer; extern;
function ClGpioInputPullup(pin: integer): integer; extern;
function ClGpioRead(pin: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
begin
  if crisp_rp2040_circuit_init <> 0 then goto 900;
  if ClGpioInputPullup(2) <> 0 then goto 900;
  writeln('PRESS');
  while ClGpioRead(2) <> 0 do
    if ClDelayMs(4) <> 0 then goto 900;
  writeln('PRESSED');
  writeln('RELEASE');
  while ClGpioRead(2) <> 1 do
    if ClDelayMs(4) <> 0 then goto 900;
  writeln('RELEASED');
  writeln('GPIO OK');
  goto 999;
900: writeln('GPIO ERROR');
999:
end.
