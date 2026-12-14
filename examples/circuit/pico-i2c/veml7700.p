{ SPDX-License-Identifier: MIT }
program Sensor(output);
label 900, 920;
var status: integer;
function crisp_rp2040_i2c_circuit_init(scl, sda: integer): integer; extern;
procedure clreport(status: integer); extern;
function ClVeml7700Begin(a, b, c: integer): integer; extern;
function ClVeml7700Sample(a, b, c: integer): integer; extern;
function ClVeml7700AmbientByte(a: integer): integer; extern;
function ClVeml7700WhiteByte(a: integer): integer; extern;
begin
  status := crisp_rp2040_i2c_circuit_init(5, 4);
  if status <> 0 then goto 900;
  status := ClVeml7700Begin(5, 4, 16);
  if status <> 0 then goto 900;
  status := ClVeml7700Sample(5, 4, 16);
  if status <> 0 then goto 900;
  status := ClVeml7700AmbientByte(0);
  if status <> 64 then goto 920;
  status := ClVeml7700AmbientByte(1);
  if status <> 156 then goto 920;
  status := ClVeml7700WhiteByte(1);
  if status <> 100 then goto 920;
  status := ClVeml7700Sample(5, 4, 0);
  if status <> -1 then goto 920;
  status := ClVeml7700AmbientByte(0);
  if status <> -1 then goto 920;
  clreport(0);
900: clreport(status);
920: clreport(1)
end.
