{ SPDX-License-Identifier: MIT }
function clmonthdays(year, month: integer): integer;
var length: integer;
begin
  length := 0;
  if (year >= 1) and (year <= 9999) and (month >= 1) and (month <= 12) then
    case month of
      1, 3, 5, 7, 8, 10, 12: length := 31;
      4, 6, 9, 11: length := 30;
      2: begin
        length := 28;
        if year mod 400 = 0 then length := 29
        else if (year mod 100 <> 0) and (year mod 4 = 0) then length := 29
      end
    end;
  clmonthdays := length
end;

function cldatevalid(year, month, day: integer): integer;
begin
  if (day >= 1) and (day <= clmonthdays(year, month)) then cldatevalid := 1
  else cldatevalid := 0
end;
