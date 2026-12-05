{ SPDX-License-Identifier: MIT }
procedure clsort(var values: clsortdata; count, first, limit: integer;
                 var status: integer);
var i, j, smallest, saved: integer;
    valid: boolean;
  function fits(value: integer): boolean;
  begin
    if maxint <= 32767 then fits := true
    else if value < -32767 then fits := value + 1 = -32767
    else fits := value <= 32767
  end;
begin
  status := 1;
  { Reject negative operands explicitly; signed bound comparisons on the
    8080 can wrap when opposite extrema are subtracted. }
  if (count >= 0) and (first >= 0) and (limit >= 0) and
     (count <= 16) and (first <= limit) and (limit <= count) then
  begin
    valid := true;
    i := 0;
    while valid and (i < count) do
    begin
      valid := fits(values[i]);
      i := i + 1
    end;
    if valid then
    begin
      i := first;
      while i + 1 < limit do
      begin
        smallest := i;
        j := i + 1;
        while j < limit do
        begin
          if values[j] < values[smallest] then smallest := j;
          j := j + 1
        end;
        saved := values[i];
        values[i] := values[smallest];
        values[smallest] := saved;
        i := i + 1
      end;
      status := 0
    end
  end
end;
