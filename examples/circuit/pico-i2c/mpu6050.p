{ SPDX-License-Identifier: MIT }
program Sensor(output);
label 900, 920;
var status: integer;
function crisp_rp2040_i2c_circuit_init(scl, sda: integer): integer; extern;
procedure clreport(status: integer); extern;
function ClMpu6050Begin(a, b, c: integer): integer; extern;
function ClMpu6050Sample(a, b, c: integer): integer; extern;
function ClMpu6050AccelXByte(a: integer): integer; extern;
function ClMpu6050AccelYByte(a: integer): integer; extern;
function ClMpu6050GyroYByte(a: integer): integer; extern;
begin
  status := crisp_rp2040_i2c_circuit_init(5, 4);
  if status <> 0 then goto 900;
  status := ClMpu6050Begin(5, 4, 104);
  if status <> 0 then goto 900;
  status := ClMpu6050Sample(5, 4, 104);
  if status <> 0 then goto 900;
  status := ClMpu6050AccelXByte(1);
  if status <> 16 then goto 920;
  status := ClMpu6050AccelYByte(1);
  if status <> 224 then goto 920;
  status := ClMpu6050GyroYByte(1);
  if status <> 25 then goto 920;
  status := ClMpu6050Sample(5, 4, 0);
  if status <> -1 then goto 920;
  status := ClMpu6050AccelXByte(0);
  if status <> -1 then goto 920;
  clreport(0);
900: clreport(status);
920: clreport(1)
end.
