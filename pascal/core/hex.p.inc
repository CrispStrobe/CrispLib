{ SPDX-License-Identifier: MIT }
function clhexdigit(code: integer): integer;
begin
  if (code >= 48) and (code <= 57) then clhexdigit := code - 48
  else if (code >= 65) and (code <= 70) then clhexdigit := code - 55
  else if (code >= 97) and (code <= 102) then clhexdigit := code - 87
  else clhexdigit := -1
end;

procedure clhexdecode(var source: clhexdata; length: integer; var dest: clhexdata;
                      capacity: integer; var written, status: integer);
var i, needed: integer;
begin
  written := 0;
  status := 1;
  if (length >= 0) and (length <= 16) and (capacity >= 0) and
     (capacity <= 16) and (length mod 2 = 0) then
  begin
    needed := length div 2;
    i := 1;
    while i <= length do
      if clhexdigit(ord(source[i])) < 0 then i := length + 2
      else i := i + 1;
    if i = length + 1 then
      if capacity < needed then status := 2
      else
      begin
        for i := 1 to needed do
          dest[i] := chr(16 * clhexdigit(ord(source[2*i-1])) +
                              clhexdigit(ord(source[2*i])));
        written := needed;
        status := 0
      end
  end
end;
