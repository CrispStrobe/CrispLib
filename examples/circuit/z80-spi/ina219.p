{ SPDX-License-Identifier: MIT }
{ The first signed code is the shunt drop in 10 microvolt steps. The other word is the raw bus register. }
program Sensor;
label 900, 920, 999;
var status: integer;
procedure SensorReport(status: integer); extern;
function ClIna219Begin(a, b, c: integer): integer; extern;
function ClIna219Sample(a, b, c: integer): integer; extern;
function ClIna219ShuntByte(a: integer): integer; extern;
function ClIna219BusByte(a: integer): integer; extern;
begin
  status := ClIna219Begin(14, 15, 64);
  if status <> 0 then goto 900;
  status := ClIna219Sample(14, 15, 64);
  if status <> 0 then goto 900;
  status := ClIna219ShuntByte(0);
  if status <> 30 then goto 920;
  status := ClIna219ShuntByte(1);
  if status <> 251 then goto 920;
  status := ClIna219BusByte(1);
  if status <> 37 then goto 920;
  status := ClIna219Sample(14, 15, 0);
  if status <> -1 then goto 920;
  status := ClIna219ShuntByte(0);
  if status <> -1 then goto 920;
  SensorReport(0);
  goto 999;
900: SensorReport(status);
  goto 999;
920: SensorReport(1);
999:
end.
