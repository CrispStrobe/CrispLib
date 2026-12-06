{ SPDX-License-Identifier: MIT }
procedure clhexencode(var source: clhexencdata; length: integer;
                      var dest: clhexencdata; capacity: integer;
                      var written, status: integer);
var i, value: integer;

  function digit(n: integer): char;
  begin
    if n < 10 then digit := chr(48 + n)
    else digit := chr(87 + n)
  end;

begin
  written := 0;
  status := 1;
  if (length >= 0) and (length <= 16) and (capacity >= 0) and (capacity <= 16) then
  begin
    status := 2;
    if length <= capacity div 2 then
    begin
      for i := length downto 1 do
      begin
        value := ord(source[i]);
        dest[2*i] := digit(value mod 16);
        dest[2*i-1] := digit(value div 16)
      end;
      written := 2*length;
      status := 0
    end
  end
end;
