{ SPDX-License-Identifier: MIT }
program Peripheral;
label 900;
var status: integer;
procedure clreport(status: integer); extern;
function ClOledPageBegin(a, b, c: integer): integer; extern;
function ClOledPageWrite(a, b, c, d, e, f: integer): integer; extern;
function crisp_rp2040_i2c_circuit_init(scl, sda: integer): integer; extern;
begin
  status := crisp_rp2040_i2c_circuit_init(5, 4);
  if status <> 0 then goto 900;
  status := ClOledPageBegin(5, 4, 60);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(5, 4, 60, 0, 10, 126);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(5, 4, 60, 0, 11, 9);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(5, 4, 60, 0, 12, 9);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(5, 4, 60, 0, 13, 9);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(5, 4, 60, 0, 14, 126);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(5, 4, 60, 7, 127, 165);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(5, 4, 60, 8, 0, 1);
  if status <> -1 then goto 900;
  clreport(0);
900: clreport(1)
end.
