{ SPDX-License-Identifier: MIT }
program SensorSnapshots(output);
label 900, 920;
const scl = 6; sda = 7;
var status: integer;
function ClTcs34725Begin(scl, sda, address: integer): integer; extern;
function ClTcs34725Sample(scl, sda, address: integer): integer; extern;
function ClTcs34725ClearByte(index: integer): integer; extern;
function ClIna219Begin(scl, sda, address: integer): integer; extern;
function ClIna219Sample(scl, sda, address: integer): integer; extern;
function ClIna219ShuntByte(index: integer): integer; extern;
function ClMpu6050Begin(scl, sda, address: integer): integer; extern;
function ClMpu6050Sample(scl, sda, address: integer): integer; extern;
function ClMpu6050AccelYByte(index: integer): integer; extern;
function ClVeml7700Begin(scl, sda, address: integer): integer; extern;
function ClVeml7700Sample(scl, sda, address: integer): integer; extern;
function ClVeml7700AmbientByte(index: integer): integer; extern;
function ClSgp30Sample(scl, sda, address: integer): integer; extern;
function ClSgp30HydrogenByte(index: integer): integer; extern;
begin

  { TCS34725 color }
  status := ClTcs34725Begin(scl, sda, 41);
  if status <> 0 then goto 900;
  status := ClTcs34725Sample(scl, sda, 41);
  if status <> 0 then goto 900;
  if ClTcs34725ClearByte(1) <> 195 then goto 920;

  { INA219 shunt current }
  status := ClIna219Begin(scl, sda, 64);
  if status <> 0 then goto 900;
  status := ClIna219Sample(scl, sda, 64);
  if status <> 0 then goto 900;
  if ClIna219ShuntByte(1) <> 251 then goto 920;

  { MPU6050 acceleration }
  status := ClMpu6050Begin(scl, sda, 104);
  if status <> 0 then goto 900;
  status := ClMpu6050Sample(scl, sda, 104);
  if status <> 0 then goto 900;
  if ClMpu6050AccelYByte(1) <> 224 then goto 920;

  { VEML7700 ambient light }
  status := ClVeml7700Begin(scl, sda, 16);
  if status <> 0 then goto 900;
  status := ClVeml7700Sample(scl, sda, 16);
  if status <> 0 then goto 900;
  if ClVeml7700AmbientByte(1) <> 156 then goto 920;

  { SGP30 raw hydrogen }
  status := ClSgp30Sample(scl, sda, 88);
  if status <> 0 then goto 900;
  if ClSgp30HydrogenByte(1) <> 38 then goto 920;

  if ClMpu6050Sample(scl, sda, 105) <> -3 then goto 920;
  if ClMpu6050AccelYByte(0) <> -1 then goto 920;
  writeln('SENSOR OK'); halt;
900: if status = -7 then begin writeln('SENSOR ID'); halt end;
  if status = -8 then begin writeln('SENSOR READY'); halt end;
  if status = -9 then begin writeln('SENSOR CRC'); halt end;
920: writeln('SENSOR ERROR');
end.
