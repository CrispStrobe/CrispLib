{ SPDX-License-Identifier: MIT }
{ Use the debounced button on PB5 to control the LED on PB3. }
program GPIOExample(output);
label 900, 999;
var state: integer;
function crisp_w65c22_circuit_init: integer; extern;
function ClGpioInput(pin: integer): integer; extern;
function ClGpioOutput(pin: integer): integer; extern;
function ClGpioRead(pin: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
function ClButtonDebounce(state, level, samples: integer): integer; extern;
function ClGpioWrite(pin, level: integer): integer; extern;
begin
  if crisp_w65c22_circuit_init <> 0 then goto 900;
  state := 1;
  if ClGpioInput(13) <> 0 then goto 900;
  if ClGpioOutput(11) <> 0 then goto 900;
  writeln('PRESS');
  repeat
    state := ClButtonDebounce(state, ClGpioRead(13), 3);
    if state < 0 then goto 900;
    if ClDelayMs(4) <> 0 then goto 900
  until state = 0;
  if ClGpioWrite(11, 1) <> 0 then goto 900;
  writeln('PRESSED');
  writeln('RELEASE');
  repeat
    state := ClButtonDebounce(state, ClGpioRead(13), 3);
    if state < 0 then goto 900;
    if ClDelayMs(4) <> 0 then goto 900
  until state = 1;
  if ClGpioWrite(11, 0) <> 0 then goto 900;
  writeln('RELEASED');
  writeln('GPIO OK');
  goto 999;
900: writeln('GPIO ERROR');
999:
end.
