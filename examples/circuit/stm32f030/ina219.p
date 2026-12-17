{ SPDX-License-Identifier: MIT }
{ The first signed code is the shunt drop in 10 microvolt steps. The other word is the raw bus register. }
program Sensor(output);
label 900, 920;
var status: integer;
procedure clreport(status: integer); extern;
function ClIna219Begin(a, b, c: integer): integer; extern;
function ClIna219Sample(a, b, c: integer): integer; extern;
function ClIna219ShuntByte(a: integer): integer; extern;
function ClIna219BusByte(a: integer): integer; extern;
begin
  status := ClIna219Begin(0, 1, 64);
  if status <> 0 then goto 900;
  status := ClIna219Sample(0, 1, 64);
  if status <> 0 then goto 900;
  status := ClIna219ShuntByte(0);
  if status <> 30 then goto 920;
  status := ClIna219ShuntByte(1);
  if status <> 251 then goto 920;
  status := ClIna219BusByte(1);
  if status <> 37 then goto 920;
  status := ClIna219Sample(0, 1, 0);
  if status <> -1 then goto 920;
  status := ClIna219ShuntByte(0);
  if status <> -1 then goto 920;
  clreport(0);
900: clreport(status);
920: clreport(1)
end.
