{ SPDX-License-Identifier: MIT }
program Sensor(output);
label 900, 920;
var status: integer;
function crisp_rp2040_i2c_circuit_init(scl, sda: integer): integer; extern;
procedure clreport(status: integer); extern;
function ClTcs34725Begin(a, b, c: integer): integer; extern;
function ClTcs34725Sample(a, b, c: integer): integer; extern;
function ClTcs34725ClearByte(a: integer): integer; extern;
function ClTcs34725BlueByte(a: integer): integer; extern;
begin
  status := crisp_rp2040_i2c_circuit_init(5, 4);
  if status <> 0 then goto 900;
  status := ClTcs34725Begin(5, 4, 41);
  if status <> 0 then goto 900;
  status := ClTcs34725Sample(5, 4, 41);
  if status <> 0 then goto 900;
  status := ClTcs34725ClearByte(0);
  if status <> 80 then goto 920;
  status := ClTcs34725ClearByte(1);
  if status <> 195 then goto 920;
  status := ClTcs34725BlueByte(1);
  if status <> 255 then goto 920;
  status := ClTcs34725Sample(5, 4, 0);
  if status <> -1 then goto 920;
  status := ClTcs34725ClearByte(0);
  if status <> -1 then goto 920;
  clreport(0);
900: clreport(status);
920: clreport(1)
end.
