{ SPDX-License-Identifier: MIT }
program Sensor;
label 900, 920, 999;
var status: integer;
procedure SensorReport(status: integer); extern;
function ClVeml7700Begin(a, b, c: integer): integer; extern;
function ClVeml7700Sample(a, b, c: integer): integer; extern;
function ClVeml7700AmbientByte(a: integer): integer; extern;
function ClVeml7700WhiteByte(a: integer): integer; extern;
begin
  status := ClVeml7700Begin(14, 15, 16);
  if status <> 0 then goto 900;
  status := ClVeml7700Sample(14, 15, 16);
  if status <> 0 then goto 900;
  status := ClVeml7700AmbientByte(0);
  if status <> 64 then goto 920;
  status := ClVeml7700AmbientByte(1);
  if status <> 156 then goto 920;
  status := ClVeml7700WhiteByte(1);
  if status <> 100 then goto 920;
  status := ClVeml7700Sample(14, 15, 0);
  if status <> -1 then goto 920;
  status := ClVeml7700AmbientByte(0);
  if status <> -1 then goto 920;
  SensorReport(0);
  goto 999;
900: SensorReport(status);
  goto 999;
920: SensorReport(1);
999:
end.
