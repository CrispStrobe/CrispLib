{ SPDX-License-Identifier: MIT }
function clisqrt(value: integer): integer;
var low, high, middle: integer;
begin
  if (value < 0) or (value > 32767) then clisqrt := -1
  else
  begin
    low := 0; high := 181;
    while low < high do
    begin
      middle := (low + high + 1) div 2;
      if middle * middle <= value then low := middle
      else high := middle - 1
    end;
    clisqrt := low
  end
end;
