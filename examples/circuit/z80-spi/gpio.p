{ SPDX-License-Identifier: MIT }
{ Use the debounced button on input B3 to control the LED on latch Q0. }
program GPIOExample;
label 900, 999;
var state: integer;
procedure ClGpioReport(phase: integer); extern;
function ClGpioInput(pin: integer): integer; extern;
function ClGpioOutput(pin: integer): integer; extern;
function ClGpioRead(pin: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
function ClButtonDebounce(state, level, samples: integer): integer; extern;
function ClGpioWrite(pin, level: integer): integer; extern;
begin
  state := 1;
  if ClGpioInput(13) <> 0 then goto 900;
  if ClGpioOutput(8) <> 0 then goto 900;
  ClGpioReport(2);
  repeat
    state := ClButtonDebounce(state, ClGpioRead(13), 3);
    if state < 0 then goto 900;
    if ClDelayMs(4) <> 0 then goto 900
  until state = 0;
  if ClGpioWrite(8, 1) <> 0 then goto 900;
  ClGpioReport(3);
  ClGpioReport(4);
  repeat
    state := ClButtonDebounce(state, ClGpioRead(13), 3);
    if state < 0 then goto 900;
    if ClDelayMs(4) <> 0 then goto 900
  until state = 1;
  if ClGpioWrite(8, 0) <> 0 then goto 900;
  ClGpioReport(5);
  ClGpioReport(0);
  goto 999;
900: ClGpioReport(1);
999:
end.
