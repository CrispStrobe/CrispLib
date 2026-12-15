{ SPDX-License-Identifier: MIT }
program Sensor;
label 900, 920, 999;
var status: integer;
procedure via_sensor_report(status: integer); extern;
function crisp_w65c22_i2c_circuit_init: integer; extern;
function ClSgp30Sample(a, b, c: integer): integer; extern;
function ClSgp30HydrogenByte(a: integer): integer; extern;
function ClSgp30EthanolByte(a: integer): integer; extern;
begin
  if crisp_w65c22_i2c_circuit_init <> 0 then goto 920;
  status := ClSgp30Sample(14, 15, 88);
  if status <> 0 then goto 900;
  status := ClSgp30HydrogenByte(0);
  if status <> 0 then goto 920;
  status := ClSgp30HydrogenByte(1);
  if status <> 38 then goto 920;
  status := ClSgp30EthanolByte(1);
  if status <> 26 then goto 920;
  status := ClSgp30Sample(14, 15, 0);
  if status <> -1 then goto 920;
  status := ClSgp30HydrogenByte(0);
  if status <> -1 then goto 920;
  via_sensor_report(0);
  goto 999;
900: via_sensor_report(status);
  goto 999;
920: via_sensor_report(1);
999:
end.
