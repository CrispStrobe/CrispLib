{ SPDX-License-Identifier: MIT }
program Sensor;
label 900, 920, 999;
var status: integer;
procedure via_sensor_report(status: integer); extern;
function crisp_w65c22_i2c_circuit_init: integer; extern;
function ClMpu6050Begin(a, b, c: integer): integer; extern;
function ClMpu6050Sample(a, b, c: integer): integer; extern;
function ClMpu6050AccelXByte(a: integer): integer; extern;
function ClMpu6050AccelYByte(a: integer): integer; extern;
function ClMpu6050GyroYByte(a: integer): integer; extern;
begin
  if crisp_w65c22_i2c_circuit_init <> 0 then goto 920;
  status := ClMpu6050Begin(14, 15, 104);
  if status <> 0 then goto 900;
  status := ClMpu6050Sample(14, 15, 104);
  if status <> 0 then goto 900;
  status := ClMpu6050AccelXByte(1);
  if status <> 16 then goto 920;
  status := ClMpu6050AccelYByte(1);
  if status <> 224 then goto 920;
  status := ClMpu6050GyroYByte(1);
  if status <> 25 then goto 920;
  status := ClMpu6050Sample(14, 15, 0);
  if status <> -1 then goto 920;
  status := ClMpu6050AccelXByte(0);
  if status <> -1 then goto 920;
  via_sensor_report(0);
  goto 999;
900: via_sensor_report(status);
  goto 999;
920: via_sensor_report(1);
999:
end.
