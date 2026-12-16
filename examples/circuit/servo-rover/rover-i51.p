{ SPDX-License-Identifier: MIT }
program Rover(output);
const leftstop = 1500; rightstop = 1500;
var side, status: integer;
procedure roverinit; extern;
function rovermove(left, right, frames: integer): integer; extern;
procedure roverhold(left, right: integer); extern;

begin
  roverinit;
  status := rovermove(leftstop, rightstop, 25);
  for side := 1 to 4 do
  begin
    if status = 0 then status := rovermove(leftstop + 200, rightstop - 200, 50);
    if status = 0 then status := rovermove(leftstop, rightstop, 10);
    if status = 0 then status := rovermove(leftstop + 150, rightstop + 150, 25);
    if status = 0 then status := rovermove(leftstop, rightstop, 10)
  end;
  roverhold(leftstop, rightstop)
end.
