{ SPDX-License-Identifier: MIT }
function clpopcount16(high, low: integer): integer;
var count: integer;
begin
  if (high < 0) or (high > 255) or (low < 0) or (low > 255) then
    clpopcount16 := -1
  else begin
    count := 0;
    while (high <> 0) or (low <> 0) do begin
      count := count + high mod 2 + low mod 2;
      high := high div 2;
      low := low div 2
    end;
    clpopcount16 := count
  end
end;
