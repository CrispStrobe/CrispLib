{ SPDX-License-Identifier: MIT }
function clceildiv(numerator, denominator: integer): integer;
var quotient: integer;
begin
  if (numerator < 0) or (numerator > 32767) or
     (denominator <= 0) or (denominator > 32767) then clceildiv := -1
  else
  begin
    quotient := numerator div denominator;
    if quotient * denominator < numerator then quotient := quotient + 1;
    clceildiv := quotient
  end
end;
