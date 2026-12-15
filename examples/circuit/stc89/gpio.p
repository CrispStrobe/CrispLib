{ SPDX-License-Identifier: MIT }
{ Use the debounced button on P1.0 to control the LED on P1.7. }
program GPIOExample(output);
label 900, 999;
var state: integer;
function ClGpioInputPullup(pin: integer): integer; extern;
function ClGpioOutput(pin: integer): integer; extern;
function ClGpioRead(pin: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
function ClButtonDebounce(state, level, samples: integer): integer; extern;
function ClGpioWrite(pin, level: integer): integer; extern;
begin
  state := 1;
  if ClGpioInputPullup(0) <> 0 then goto 900;
  if ClGpioOutput(7) <> 0 then goto 900;
  writeln('PRESS');
  repeat
    state := ClButtonDebounce(state, ClGpioRead(0), 3);
    if state < 0 then goto 900;
    if ClDelayMs(4) <> 0 then goto 900
  until state = 0;
  if ClGpioWrite(7, 1) <> 0 then goto 900;
  writeln('PRESSED');
  writeln('RELEASE');
  repeat
    state := ClButtonDebounce(state, ClGpioRead(0), 3);
    if state < 0 then goto 900;
    if ClDelayMs(4) <> 0 then goto 900
  until state = 1;
  if ClGpioWrite(7, 0) <> 0 then goto 900;
  writeln('RELEASED');
  writeln('GPIO OK');
  goto 999;
900: writeln('GPIO ERROR');
999:
end.
