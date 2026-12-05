{ SPDX-License-Identifier: MIT }
procedure clsearch(var values: clsearchdata; length, key: integer;
                   var position, found, status: integer);
var lo, hi, mid, index: integer;
    valid: boolean;
  function fits(value: integer): boolean;
  begin
    { Avoid a literal whose positive magnitude exceeds a 16-bit integer. }
    if maxint <= 32767 then fits := true
    else if value < -32767 then fits := value + 1 = -32767
    else fits := value <= 32767
  end;
begin
  status := 1;
  if (length >= 0) and (length <= 16) and fits(key) then
  begin
    index := 0; valid := true;
    while valid and (index < length) do
    begin
      valid := fits(values[index]);
      index := index + 1
    end;
    if valid then
    begin
      lo := 0; hi := length;
      while lo < hi do
      begin
        mid := lo + (hi - lo) div 2;
        if values[mid] < key then lo := mid + 1 else hi := mid
      end;
      position := lo;
      found := 0;
      if lo < length then
        if values[lo] = key then found := 1;
      status := 0
    end
  end
end;
