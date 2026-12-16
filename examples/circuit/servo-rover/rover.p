{ SPDX-License-Identifier: MIT }
program rover(output);
const leftPin = 16; rightPin = 17; leftStop = 1500; rightStop = 1500;
var side, status, stopped: integer;
function crisp_rp2040_circuit_init: integer; extern;
function ClServoPairUs(leftpin, rightpin, leftus, rightus, frames: integer): integer; extern;
procedure clreport(status: integer); extern;
begin
  status := crisp_rp2040_circuit_init;
  if status <> 0 then begin clreport(status); halt end;
  status := ClServoPairUs(leftPin, rightPin, leftStop, rightStop, 25);
  for side := 1 to 4 do begin
    if status = 0 then status := ClServoPairUs(leftPin, rightPin, leftStop + 200, rightStop - 200, 50);
    if status = 0 then status := ClServoPairUs(leftPin, rightPin, leftStop, rightStop, 10);
    if status = 0 then status := ClServoPairUs(leftPin, rightPin, leftStop + 150, rightStop + 150, 25);
    if status = 0 then status := ClServoPairUs(leftPin, rightPin, leftStop, rightStop, 10)
  end;
  stopped := ClServoPairUs(leftPin, rightPin, leftStop, rightStop, 25);
  if status <> 0 then clreport(status) else clreport(stopped)
end.
