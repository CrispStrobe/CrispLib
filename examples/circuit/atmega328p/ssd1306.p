{ SPDX-License-Identifier: MIT }
program Peripheral;
label 900, 999;
var status: integer;
procedure BusOk; extern;
procedure BusError; extern;
function ClOledPageBegin(a, b, c: integer): integer; extern;
function ClOledPageWrite(a, b, c, d, e, f: integer): integer; extern;
begin
  status := ClOledPageBegin(19, 18, 60);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(19, 18, 60, 0, 10, 126);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(19, 18, 60, 0, 11, 9);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(19, 18, 60, 0, 12, 9);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(19, 18, 60, 0, 13, 9);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(19, 18, 60, 0, 14, 126);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(19, 18, 60, 7, 127, 165);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(19, 18, 60, 8, 0, 1);
  if status <> -1 then goto 900;
  BusOk;
  goto 999;
900: BusError;
999:
end.
