program technicframe(output);
var axis: array[1..4] of integer;
    i: integer;
begin
  axis[1] := 3;
  for i := 2 to 4 do axis[i] := 0;
  write('TD');
  for i := 1 to 4 do write(chr(ord('H')+axis[i]));
  writeln
end.
