{ SPDX-License-Identifier: MIT }
program Sensor;
label 900, 920, 999;
var status: integer;
procedure via_sensor_report(status: integer); extern;
function crisp_w65c22_i2c_circuit_init: integer; extern;
function ClTcs34725Begin(a, b, c: integer): integer; extern;
function ClTcs34725Sample(a, b, c: integer): integer; extern;
function ClTcs34725ClearByte(a: integer): integer; extern;
function ClTcs34725BlueByte(a: integer): integer; extern;
begin
  if crisp_w65c22_i2c_circuit_init <> 0 then goto 920;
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
  via_sensor_report(0);
  goto 999;
900: via_sensor_report(status);
  goto 999;
920: via_sensor_report(1);
999:
end.
