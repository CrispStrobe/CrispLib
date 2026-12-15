{ SPDX-License-Identifier: MIT }
{ Switch the LED on GP13 off and on. }
program GPIOExample(output);
label 900, 999;
function crisp_rp2040_circuit_init: integer; extern;
function ClGpioOutput(pin: integer): integer; extern;
function ClGpioWrite(pin, level: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
begin
  if crisp_rp2040_circuit_init <> 0 then goto 900;
  if ClGpioOutput(13) <> 0 then goto 900;
  if ClGpioWrite(13, 1) <> 0 then goto 900;
  if ClDelayMs(80) <> 0 then goto 900;
  if ClGpioWrite(13, 0) <> 0 then goto 900;
  if ClDelayMs(80) <> 0 then goto 900;
  if ClGpioWrite(13, 1) <> 0 then goto 900;
  writeln('GPIO OK');
  goto 999;
900: writeln('GPIO ERROR');
999:
end.
