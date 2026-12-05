{ SPDX-License-Identifier: MIT }
function clprngnext(state: integer): integer;
var step: integer;
begin
  if (state < 1) or (state > 30268) then clprngnext := 0
  else
  begin
    step := 171 * (state mod 177) - 2 * (state div 177);
    if step < 0 then step := step + 30269;
    clprngnext := step
  end
end;
