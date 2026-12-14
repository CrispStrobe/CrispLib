{ SPDX-License-Identifier: MIT }
program Sensor;
label 900, 920, 999;
var status: integer;
procedure SensorReport(status: integer); extern;
function ClMpu6050Begin(a, b, c: integer): integer; extern;
function ClMpu6050Sample(a, b, c: integer): integer; extern;
function ClMpu6050AccelXByte(a: integer): integer; extern;
function ClMpu6050AccelYByte(a: integer): integer; extern;
function ClMpu6050GyroYByte(a: integer): integer; extern;
begin
  status := ClMpu6050Begin(19, 18, 104);
  if status <> 0 then goto 900;
  status := ClMpu6050Sample(19, 18, 104);
  if status <> 0 then goto 900;
  status := ClMpu6050AccelXByte(1);
  if status <> 16 then goto 920;
  status := ClMpu6050AccelYByte(1);
  if status <> 224 then goto 920;
  status := ClMpu6050GyroYByte(1);
  if status <> 25 then goto 920;
  status := ClMpu6050Sample(19, 18, 0);
  if status <> -1 then goto 920;
  status := ClMpu6050AccelXByte(0);
  if status <> -1 then goto 920;
  SensorReport(0);
  goto 999;
900: SensorReport(status);
  goto 999;
920: SensorReport(1);
999:
end.
