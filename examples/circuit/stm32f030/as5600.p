{ SPDX-License-Identifier: MIT }
{ The raw angle has 4096 steps per turn. Code 3072 represents 270 degrees. }
program Peripheral(output);
label 900;
var status: integer;
procedure clreport(status: integer); extern;
function ClAngleRaw(a, b: integer): integer; extern;
function ClAngleFiltered(a, b: integer): integer; extern;
function ClAngleMagnitude(a, b: integer): integer; extern;
begin
  status := ClAngleRaw(0, 1);
  if status <> 3072 then goto 900;
  status := ClAngleFiltered(0, 1);
  if status <> 3072 then goto 900;
  status := ClAngleMagnitude(0, 1);
  if status <> 3000 then goto 900;
  status := ClAngleRaw(0, 0);
  if status <> -1 then goto 900;
  clreport(0);
900: clreport(1)
end.
