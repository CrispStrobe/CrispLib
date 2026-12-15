{ SPDX-License-Identifier: MIT }
program Peripheral;
label 900, 999;
var status: integer;
procedure via_bus_report(status: integer); extern;
function crisp_w65c22_i2c_circuit_init: integer; extern;
function ClAngleRaw(a, b: integer): integer; extern;
function ClAngleFiltered(a, b: integer): integer; extern;
function ClAngleMagnitude(a, b: integer): integer; extern;
begin
  if crisp_w65c22_i2c_circuit_init <> 0 then goto 900;
  status := ClAngleRaw(14, 15);
  if status <> 3072 then goto 900;
  status := ClAngleFiltered(14, 15);
  if status <> 3072 then goto 900;
  status := ClAngleMagnitude(14, 15);
  if status <> 3000 then goto 900;
  status := ClAngleRaw(14, 14);
  if status <> -1 then goto 900;
  via_bus_report(0);
  goto 999;
900: via_bus_report(1);
999:
end.
