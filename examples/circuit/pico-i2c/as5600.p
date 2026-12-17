{ SPDX-License-Identifier: MIT }
{ The raw angle has 4096 steps per turn. Code 3072 represents 270 degrees. }
program Peripheral;
label 900;
var status: integer;
procedure clreport(status: integer); extern;
function ClAngleRaw(a, b: integer): integer; extern;
function ClAngleFiltered(a, b: integer): integer; extern;
function ClAngleMagnitude(a, b: integer): integer; extern;
function crisp_rp2040_i2c_circuit_init(scl, sda: integer): integer; extern;
begin
  status := crisp_rp2040_i2c_circuit_init(5, 4);
  if status <> 0 then goto 900;
  status := ClAngleRaw(5, 4);
  if status <> 3072 then goto 900;
  status := ClAngleFiltered(5, 4);
  if status <> 3072 then goto 900;
  status := ClAngleMagnitude(5, 4);
  if status <> 3000 then goto 900;
  status := ClAngleRaw(5, 5);
  if status <> -1 then goto 900;
  clreport(0);
900: clreport(1)
end.
