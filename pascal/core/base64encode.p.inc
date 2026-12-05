{ SPDX-License-Identifier: MIT }
function clb64letter(digit: integer): char;
begin
  if digit < 26 then clb64letter := chr(65 + digit)
  else if digit < 52 then clb64letter := chr(97 + digit - 26)
  else if digit < 62 then clb64letter := chr(48 + digit - 52)
  else if digit = 62 then clb64letter := '+'
  else clb64letter := '/'
end;

procedure clb64encode(var source: clb64encdata; length: integer;
                      var dest: clb64encdata; capacity: integer;
                      var written, status: integer);
var groups, i, j, a, b, c: integer;
begin
  written := 0;
  status := 1;
  if (length >= 0) and (length <= 16) and (capacity >= 0) and (capacity <= 16) then
  begin
    groups := (length + 2) div 3;
    status := 2;
    if groups * 4 <= capacity then
    begin
      { Snapshot each triple, starting at the tail, for same-buffer expansion. }
      for i := groups downto 1 do
      begin
        j := 3*i - 2;
        a := ord(source[j]); b := 0; c := 0;
        if j < length then b := ord(source[j+1]);
        if j+1 < length then c := ord(source[j+2]);
        dest[4*i-3] := clb64letter(a div 4);
        dest[4*i-2] := clb64letter((a mod 4)*16 + b div 16);
        if j < length then dest[4*i-1] := clb64letter((b mod 16)*4 + c div 64)
        else dest[4*i-1] := '=';
        if j+1 < length then dest[4*i] := clb64letter(c mod 64)
        else dest[4*i] := '='
      end;
      written := 4 * groups;
      status := 0
    end
  end
end;
