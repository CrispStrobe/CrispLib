{ SPDX-License-Identifier: MIT }
program Peripheral;
label 900, 999;
var status: integer;
procedure BusOk; extern;
procedure BusError; extern;
function ClMatrixSelect(a, b, c: integer): integer; extern;
function ClMatrixPairBegin(nearIntensity, farIntensity: integer): integer; extern;
function ClMatrixPairRow(row, nearPixels, farPixels: integer): integer; extern;
begin
  status := ClMatrixSelect(13, 11, 10);
  if status <> 0 then goto 900;
  status := ClMatrixPairBegin(4, 2);
  if status <> 0 then goto 900;
  status := ClMatrixPairRow(0, 0, 65);
  if status <> 0 then goto 900;
  status := ClMatrixPairRow(7, 2, 1);
  if status <> 0 then goto 900;
  BusOk;
  goto 999;
900: BusError;
999:
end.
