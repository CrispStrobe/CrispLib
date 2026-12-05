{ SPDX-License-Identifier: MIT }
function clb64value(ch: char): integer;
var c: integer;
begin
  c := ord(ch);
  if (c >= 65) and (c <= 90) then clb64value := c - 65
  else if (c >= 97) and (c <= 122) then clb64value := c - 71
  else if (c >= 48) and (c <= 57) then clb64value := c + 4
  else if c = 43 then clb64value := 62
  else if c = 47 then clb64value := 63
  else clb64value := -1
end;

procedure clb64decode(var source: clb64data; length: integer; var dest: clb64data;
                      capacity: integer; var written, status: integer);
var i, j, a, b, c, d, needed, padding: integer;
    valid: boolean;
begin
  written := 0;
  status := 1;
  valid := (length >= 0) and (length <= 16) and (length mod 4 = 0)
       and (capacity >= 0) and (capacity <= 16);
  i := 1;
  padding := 0;
  while valid and (i <= length) do
  begin
    a := clb64value(source[i]);
    b := clb64value(source[i+1]);
    c := clb64value(source[i+2]);
    d := clb64value(source[i+3]);
    valid := (a >= 0) and (b >= 0);
    if c < 0 then
    begin
      padding := 2;
      valid := valid and (i+3 = length) and (source[i+2] = '=') and
               (source[i+3] = '=') and (b mod 16 = 0)
    end
    else if d < 0 then
    begin
      padding := 1;
      valid := valid and (i+3 = length) and (source[i+3] = '=') and (c mod 4 = 0)
    end;
    i := i+4
  end;
  if valid then
  begin
    needed := (length div 4)*3 - padding;
    if needed > capacity then status := 2
    else
    begin
      i := 1;
      j := 1;
      while i <= length do
      begin
        a := clb64value(source[i]); b := clb64value(source[i+1]);
        c := clb64value(source[i+2]); d := clb64value(source[i+3]);
        dest[j] := chr(a*4 + b div 16);
        if c >= 0 then dest[j+1] := chr((b mod 16)*16 + c div 4);
        if d >= 0 then dest[j+2] := chr((c mod 4)*64 + d);
        i := i+4;
        j := j+3
      end;
      written := needed;
      status := 0
    end
  end
end;
