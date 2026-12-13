{ SPDX-License-Identifier: MIT }
program Sensor(output);
label 900, 920;
var status: integer;
function ClVeml7700Begin(a, b, c: integer): integer; extern;
function ClVeml7700Sample(a, b, c: integer): integer; extern;
function ClVeml7700AmbientByte(a: integer): integer; extern;
function ClVeml7700WhiteByte(a: integer): integer; extern;
begin
  status := ClVeml7700Begin(6, 7, 16);
  if status <> 0 then goto 900;
  status := ClVeml7700Sample(6, 7, 16);
  if status <> 0 then goto 900;
  status := ClVeml7700AmbientByte(0);
  if status <> 64 then goto 920;
  status := ClVeml7700AmbientByte(1);
  if status <> 156 then goto 920;
  status := ClVeml7700WhiteByte(1);
  if status <> 100 then goto 920;
  status := ClVeml7700Sample(6, 7, 0);
  if status <> -1 then goto 920;
  status := ClVeml7700AmbientByte(0);
  if status <> -1 then goto 920;
  writeln('SENSOR OK'); halt;
900: goto 920;
920: writeln('SENSOR ERROR');
end.
