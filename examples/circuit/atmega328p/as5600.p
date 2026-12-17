{ SPDX-License-Identifier: MIT }
{ The raw angle has 4096 steps per turn. Code 3072 represents 270 degrees. }
program Peripheral;
label 900, 999;
var status: integer;
procedure BusOk; extern;
procedure BusError; extern;
function ClAngleRaw(a, b: integer): integer; extern;
function ClAngleFiltered(a, b: integer): integer; extern;
function ClAngleMagnitude(a, b: integer): integer; extern;
begin
  status := ClAngleRaw(19, 18);
  if status <> 3072 then goto 900;
  status := ClAngleFiltered(19, 18);
  if status <> 3072 then goto 900;
  status := ClAngleMagnitude(19, 18);
  if status <> 3000 then goto 900;
  status := ClAngleRaw(19, 19);
  if status <> -1 then goto 900;
  BusOk;
  goto 999;
900: BusError;
999:
end.
