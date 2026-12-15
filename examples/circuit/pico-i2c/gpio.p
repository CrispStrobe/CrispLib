{ SPDX-License-Identifier: MIT }
{ Use the debounced button on GP2 to control the LED on GP13. }
program GPIOExample(output);
label 900, 999;
var state: integer;
function crisp_rp2040_circuit_init: integer; extern;
function ClGpioInputPullup(pin: integer): integer; extern;
function ClGpioOutput(pin: integer): integer; extern;
function ClGpioRead(pin: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
function ClButtonDebounce(state, level, samples: integer): integer; extern;
function ClGpioWrite(pin, level: integer): integer; extern;
begin
  if crisp_rp2040_circuit_init <> 0 then goto 900;
  state := 1;
  if ClGpioInputPullup(2) <> 0 then goto 900;
  if ClGpioOutput(13) <> 0 then goto 900;
  writeln('PRESS');
  repeat
    state := ClButtonDebounce(state, ClGpioRead(2), 3);
    if state < 0 then goto 900;
    if ClDelayMs(4) <> 0 then goto 900
  until state = 0;
  if ClGpioWrite(13, 1) <> 0 then goto 900;
  writeln('PRESSED');
  writeln('RELEASE');
  repeat
    state := ClButtonDebounce(state, ClGpioRead(2), 3);
    if state < 0 then goto 900;
    if ClDelayMs(4) <> 0 then goto 900
  until state = 1;
  if ClGpioWrite(13, 0) <> 0 then goto 900;
  writeln('RELEASED');
  writeln('GPIO OK');
  goto 999;
900: writeln('GPIO ERROR');
999:
end.
