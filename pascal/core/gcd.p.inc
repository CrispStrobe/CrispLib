{ SPDX-License-Identifier: MIT }
function clgcd(a, b: integer): integer;
var remainder: integer;
begin
  if (a < 0) or (b < 0) or (a > 32767) or (b > 32767) then
    clgcd := -1
  else begin
    while b <> 0 do begin
      remainder := a mod b;
      a := b;
      b := remainder
    end;
    clgcd := a
  end
end;
