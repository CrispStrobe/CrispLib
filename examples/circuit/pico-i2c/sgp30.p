{ SPDX-License-Identifier: MIT }
program Sensor(output);
label 900, 920;
var status: integer;
function crisp_rp2040_i2c_circuit_init(scl, sda: integer): integer; extern;
procedure clreport(status: integer); extern;
function ClSgp30Sample(a, b, c: integer): integer; extern;
function ClSgp30HydrogenByte(a: integer): integer; extern;
function ClSgp30EthanolByte(a: integer): integer; extern;
begin
  status := crisp_rp2040_i2c_circuit_init(5, 4);
  if status <> 0 then goto 900;
  status := ClSgp30Sample(5, 4, 88);
  if status <> 0 then goto 900;
  status := ClSgp30HydrogenByte(0);
  if status <> 0 then goto 920;
  status := ClSgp30HydrogenByte(1);
  if status <> 38 then goto 920;
  status := ClSgp30EthanolByte(1);
  if status <> 26 then goto 920;
  status := ClSgp30Sample(5, 4, 0);
  if status <> -1 then goto 920;
  status := ClSgp30HydrogenByte(0);
  if status <> -1 then goto 920;
  clreport(0);
900: clreport(status);
920: clreport(1)
end.
