{ SPDX-License-Identifier: MIT }
program Sensor;
label 900, 920, 999;
var status: integer;
procedure SensorReport(status: integer); extern;
function ClTcs34725Begin(a, b, c: integer): integer; extern;
function ClTcs34725Sample(a, b, c: integer): integer; extern;
function ClTcs34725ClearByte(a: integer): integer; extern;
function ClTcs34725BlueByte(a: integer): integer; extern;
begin
  status := ClTcs34725Begin(14, 15, 41);
  if status <> 0 then goto 900;
  status := ClTcs34725Sample(14, 15, 41);
  if status <> 0 then goto 900;
  status := ClTcs34725ClearByte(0);
  if status <> 80 then goto 920;
  status := ClTcs34725ClearByte(1);
  if status <> 195 then goto 920;
  status := ClTcs34725BlueByte(1);
  if status <> 255 then goto 920;
  status := ClTcs34725Sample(14, 15, 0);
  if status <> -1 then goto 920;
  status := ClTcs34725ClearByte(0);
  if status <> -1 then goto 920;
  SensorReport(0);
  goto 999;
900: SensorReport(status);
  goto 999;
920: SensorReport(1);
999:
end.
