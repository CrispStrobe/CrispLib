{ SPDX-License-Identifier: MIT }
program Peripheral;
label 900;
var status: integer;
procedure clreport(status: integer); extern;
function ClMatrixSelect(a, b, c: integer): integer; extern;
function ClMatrixPairBegin(nearIntensity, farIntensity: integer): integer; extern;
function ClMatrixPairRow(row, nearPixels, farPixels: integer): integer; extern;
function crisp_rp2040_circuit_init: integer; extern;
begin
  status := crisp_rp2040_circuit_init;
  if status <> 0 then goto 900;
  status := ClMatrixSelect(18, 19, 17);
  if status <> 0 then goto 900;
  status := ClMatrixPairBegin(4, 2);
  if status <> 0 then goto 900;
  status := ClMatrixPairRow(0, 0, 65);
  if status <> 0 then goto 900;
  status := ClMatrixPairRow(7, 2, 1);
  if status <> 0 then goto 900;
  clreport(0);
900: clreport(1)
end.
