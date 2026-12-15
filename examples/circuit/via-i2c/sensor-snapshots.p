(* SPDX-License-Identifier: MIT *)
program sensor_snapshots;
label 900, 999;
const scl = 14; sda = 15;
var status: integer;
function ClTcs34725ClearByte(byteindex: integer): integer; extern;
function ClTcs34725Begin(scl, sda, address: integer): integer; extern;
function ClTcs34725Sample(scl, sda, address: integer): integer; extern;
function ClTcs34725BlueByte(byteindex: integer): integer; extern;
function ClIna219Begin(scl, sda, address: integer): integer; extern;
function ClIna219Sample(scl, sda, address: integer): integer; extern;
function ClIna219ShuntByte(byteindex: integer): integer; extern;
function ClIna219BusByte(byteindex: integer): integer; extern;
function ClMpu6050Begin(scl, sda, address: integer): integer; extern;
function ClMpu6050Sample(scl, sda, address: integer): integer; extern;
function ClMpu6050AccelYByte(byteindex: integer): integer; extern;
function ClMpu6050GyroXByte(byteindex: integer): integer; extern;
function ClVeml7700Begin(scl, sda, address: integer): integer; extern;
function ClVeml7700Sample(scl, sda, address: integer): integer; extern;
function ClVeml7700AmbientByte(byteindex: integer): integer; extern;
function ClVeml7700WhiteByte(byteindex: integer): integer; extern;
function ClSgp30Sample(scl, sda, address: integer): integer; extern;
function ClSgp30HydrogenByte(byteindex: integer): integer; extern;
function ClSgp30EthanolByte(byteindex: integer): integer; extern;
function crisp_w65c22_i2c_circuit_init: integer; extern;
procedure via_sensor_report(status: integer); extern;

begin
  status := crisp_w65c22_i2c_circuit_init;
  if status <> 0 then goto 900;

  (* Initial cache *)
  status := ClTcs34725ClearByte(0);
  if status <> -1 then goto 900;

  (* TCS34725 color *)
  status := ClTcs34725Begin(scl, sda, 41);
  if status <> 0 then goto 900;
  status := ClTcs34725Sample(scl, sda, 41);
  if status <> 0 then goto 900;
  status := ClTcs34725ClearByte(0);
  if status <> 80 then goto 900;
  status := ClTcs34725ClearByte(1);
  if status <> 195 then goto 900;
  status := ClTcs34725BlueByte(1);
  if status <> 255 then goto 900;

  (* INA219 shunt and bus readings *)
  status := ClIna219Begin(scl, sda, 64);
  if status <> 0 then goto 900;
  status := ClIna219Sample(scl, sda, 64);
  if status <> 0 then goto 900;
  status := ClIna219ShuntByte(0);
  if status <> 30 then goto 900;
  status := ClIna219ShuntByte(1);
  if status <> 251 then goto 900;
  status := ClIna219BusByte(0);
  if status <> 130 then goto 900;
  status := ClIna219BusByte(1);
  if status <> 37 then goto 900;

  (* MPU6050 acceleration and rotation *)
  status := ClMpu6050Begin(scl, sda, 104);
  if status <> 0 then goto 900;
  status := ClMpu6050Sample(scl, sda, 104);
  if status <> 0 then goto 900;
  status := ClMpu6050AccelYByte(0);
  if status <> 0 then goto 900;
  status := ClMpu6050AccelYByte(1);
  if status <> 224 then goto 900;
  status := ClMpu6050GyroXByte(0);
  if status <> 196 then goto 900;
  status := ClMpu6050GyroXByte(1);
  if status <> 245 then goto 900;

  (* VEML7700 ambient and white light *)
  status := ClVeml7700Begin(scl, sda, 16);
  if status <> 0 then goto 900;
  status := ClVeml7700Sample(scl, sda, 16);
  if status <> 0 then goto 900;
  status := ClVeml7700AmbientByte(0);
  if status <> 64 then goto 900;
  status := ClVeml7700AmbientByte(1);
  if status <> 156 then goto 900;
  status := ClVeml7700WhiteByte(1);
  if status <> 100 then goto 900;

  (* SGP30 raw gas readings *)
  status := ClSgp30Sample(scl, sda, 88);
  if status <> 0 then goto 900;
  status := ClSgp30HydrogenByte(0);
  if status <> 0 then goto 900;
  status := ClSgp30HydrogenByte(1);
  if status <> 38 then goto 900;
  status := ClSgp30EthanolByte(1);
  if status <> 26 then goto 900;

  (* An unoccupied address must return NACK and clear the cache *)
  status := ClMpu6050Sample(scl, sda, 105);
  if status <> -3 then goto 900;
  status := ClMpu6050AccelYByte(0);
  if status <> -1 then goto 900;
  via_sensor_report(0);
  goto 999;
900:
  if (status >= -9) and (status <= -7) and (ClTcs34725ClearByte(0) = -1) then
    via_sensor_report(status)
  else
    via_sensor_report(1);
999:
end.
