{ SPDX-License-Identifier: MIT }
function CrispBCDDecode(value: integer): integer;
var tens, units: integer;
begin
  CrispBCDDecode := -1;
  if (value >= 0) and (value <= 255) then
  begin
    tens := value div 16;
    units := value mod 16;
    if (tens <= 9) and (units <= 9) then
      CrispBCDDecode := tens * 10 + units
  end
end;
