{ SPDX-License-Identifier: MIT }
{ The raw angle has 4096 steps per turn. Code 3072 represents 270 degrees. }
program Peripheral(output);
label 900;
var status: integer;
function ClAngleRaw(a, b: integer): integer; extern;
function ClAngleFiltered(a, b: integer): integer; extern;
function ClAngleMagnitude(a, b: integer): integer; extern;
begin
  status := ClAngleRaw(6, 7);
  if status <> 3072 then goto 900;
  status := ClAngleFiltered(6, 7);
  if status <> 3072 then goto 900;
  status := ClAngleMagnitude(6, 7);
  if status <> 3000 then goto 900;
  status := ClAngleRaw(6, 5);
  if status <> -1 then goto 900;
  writeln('BUS OK'); halt;
900: writeln('BUS ERROR');
end.
