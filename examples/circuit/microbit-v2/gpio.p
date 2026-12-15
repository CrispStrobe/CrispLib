{ SPDX-License-Identifier: MIT }
{ Use the debounced button on P0 to control the LED on P16. }
program GPIOExample(output);
label 900, 999;
var state: integer;
procedure ClReport(status: integer); extern;
procedure ClStep(phase: integer); extern;
function ClGpioInputPullup(pin: integer): integer; extern;
function ClGpioOutput(pin: integer): integer; extern;
function ClGpioRead(pin: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
function ClButtonDebounce(state, level, samples: integer): integer; extern;
function ClGpioWrite(pin, level: integer): integer; extern;
begin
  state := 1;
  if ClGpioInputPullup(0) <> 0 then goto 900;
  if ClGpioOutput(16) <> 0 then goto 900;
  ClStep(1);
  repeat
    state := ClButtonDebounce(state, ClGpioRead(0), 3);
    if state < 0 then goto 900;
    if ClDelayMs(4) <> 0 then goto 900
  until state = 0;
  if ClGpioWrite(16, 1) <> 0 then goto 900;
  ClStep(6);
  ClStep(2);
  repeat
    state := ClButtonDebounce(state, ClGpioRead(0), 3);
    if state < 0 then goto 900;
    if ClDelayMs(4) <> 0 then goto 900
  until state = 1;
  if ClGpioWrite(16, 0) <> 0 then goto 900;
  ClStep(7);
  ClReport(0);
  goto 999;
900: ClReport(1);
999:
end.
