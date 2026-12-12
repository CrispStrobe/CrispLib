(* SPDX-License-Identifier: MIT *)
program button_led;
label 900;
var state, level, status: integer;
function ClGpioInputPullup(pin: integer): integer; extern;
function ClGpioOutput(pin: integer): integer; extern;
function ClGpioRead(pin: integer): integer; extern;
function ClGpioWrite(pin, level: integer): integer; extern;
function ClButtonDebounce(state, level, samples: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
begin
  state := 0;
  if ClGpioInputPullup(0) = 0 then
    if ClGpioOutput(16) = 0 then
    begin
      while true do
      begin
        level := ClGpioRead(0);
        if level < 0 then goto 900;
        state := ClButtonDebounce(state, 1 - level, 5);
        if state < 0 then goto 900;
        if ClGpioWrite(16, ord(odd(state))) <> 0 then goto 900;
        if ClDelayMs(5) <> 0 then goto 900
      end;
900:  status := ClGpioWrite(16, 0);
      if status <> 0 then halt
    end
end.
