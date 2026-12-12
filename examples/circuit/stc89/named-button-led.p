program NamedButtonLed(output);
{ SPDX-License-Identifier: MIT }
function ClGpioInputPullup(pin: integer): integer; extern;
function ClGpioOutput(pin: integer): integer; extern;
function ClGpioRead(pin: integer): integer; extern;
function ClGpioWrite(pin, level: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
function ClButtonDebounce(state, level, samples: integer): integer; extern;
var state, level, status: integer;

begin
  status := ClGpioInputPullup(0);
  if status = 0 then status := ClGpioOutput(7);
  if status = 0 then status := ClGpioWrite(7, 1);
  state := 0;
  while status = 0 do
  begin
    status := ClDelayMs(1);
    if status = 0 then
    begin
      level := ClGpioRead(0);
      if level < 0 then status := level
      else
      begin
        state := ClButtonDebounce(state, 1 - level, 5);
        if state < 0 then status := state
        else status := ClGpioWrite(7, 1 - state mod 2)
      end
    end
  end;
  writeln('GPIO ERROR ', status:1)
end.
