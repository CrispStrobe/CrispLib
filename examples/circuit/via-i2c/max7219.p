{ SPDX-License-Identifier: MIT }
program Peripheral;
label 900, 999;
var status: integer;
procedure via_bus_report(status: integer); extern;
function crisp_w65c22_i2c_circuit_init: integer; extern;
function ClMatrixSelect(a, b, c: integer): integer; extern;
function ClMatrixBegin(a: integer): integer; extern;
function ClMatrixRow(a, b: integer): integer; extern;
begin
  if crisp_w65c22_i2c_circuit_init <> 0 then goto 900;
  status := ClMatrixSelect(8, 9, 10);
  if status <> 0 then goto 900;
  status := ClMatrixBegin(7);
  if status <> 0 then goto 900;
  status := ClMatrixRow(0, 129);
  if status <> 0 then goto 900;
  status := ClMatrixRow(1, 66);
  if status <> 0 then goto 900;
  status := ClMatrixRow(2, 36);
  if status <> 0 then goto 900;
  status := ClMatrixRow(3, 24);
  if status <> 0 then goto 900;
  status := ClMatrixRow(4, 24);
  if status <> 0 then goto 900;
  status := ClMatrixRow(5, 36);
  if status <> 0 then goto 900;
  status := ClMatrixRow(6, 66);
  if status <> 0 then goto 900;
  status := ClMatrixRow(7, 129);
  if status <> 0 then goto 900;
  status := ClMatrixRow(8, 255);
  if status <> -1 then goto 900;
  via_bus_report(0);
  goto 999;
900: via_bus_report(1);
999:
end.
