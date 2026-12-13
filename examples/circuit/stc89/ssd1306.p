{ SPDX-License-Identifier: MIT }
program Peripheral(output);
label 900;
var status: integer;
function ClOledPageBegin(a, b, c: integer): integer; extern;
function ClOledPageWrite(a, b, c, d, e, f: integer): integer; extern;
begin
  status := ClOledPageBegin(6, 7, 60);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(6, 7, 60, 0, 10, 126);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(6, 7, 60, 0, 11, 9);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(6, 7, 60, 0, 12, 9);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(6, 7, 60, 0, 13, 9);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(6, 7, 60, 0, 14, 126);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(6, 7, 60, 7, 127, 165);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(6, 7, 60, 8, 0, 1);
  if status <> -1 then goto 900;
  writeln('BUS OK'); halt;
900: writeln('BUS ERROR');
end.
