{ SPDX-License-Identifier: MIT }
program Peripheral;
label 900, 999;
var status: integer;
procedure via_bus_report(status: integer); extern;
function crisp_w65c22_i2c_circuit_init: integer; extern;
function ClOledPageBegin(a, b, c: integer): integer; extern;
function ClOledPageWrite(a, b, c, d, e, f: integer): integer; extern;
begin
  if crisp_w65c22_i2c_circuit_init <> 0 then goto 900;
  status := ClOledPageBegin(14, 15, 60);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(14, 15, 60, 0, 10, 126);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(14, 15, 60, 0, 11, 9);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(14, 15, 60, 0, 12, 9);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(14, 15, 60, 0, 13, 9);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(14, 15, 60, 0, 14, 126);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(14, 15, 60, 7, 127, 165);
  if status <> 0 then goto 900;
  status := ClOledPageWrite(14, 15, 60, 8, 0, 1);
  if status <> -1 then goto 900;
  via_bus_report(0);
  goto 999;
900: via_bus_report(1);
999:
end.
