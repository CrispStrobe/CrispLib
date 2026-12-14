{ SPDX-License-Identifier: MIT }
program Peripheral;
label 900;
var status: integer;
procedure clreport(status: integer); extern;
function ClMatrixSelect(a, b, c: integer): integer; extern;
function ClMatrixBegin(a: integer): integer; extern;
function ClMatrixRow(a, b: integer): integer; extern;
function crisp_rp2040_circuit_init: integer; extern;
begin
  status := crisp_rp2040_circuit_init;
  if status <> 0 then goto 900;
  status := ClMatrixSelect(18, 19, 17);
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
  clreport(0);
900: clreport(1)
end.
