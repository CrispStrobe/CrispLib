{ SPDX-License-Identifier: MIT }
program Peripheral(output);
label 900;
var status: integer;
function crisp_rp2040_circuit_init: integer; extern;
procedure clreport(status: integer); extern;
function ClServoPulse(a, b, c: integer): integer; extern;
begin
  status := crisp_rp2040_circuit_init;
  if status <> 0 then goto 900;
  status := ClServoPulse(9, 1, 12);
  if status <> 0 then goto 900;
  status := ClServoPulse(9, 2, 12);
  if status <> 0 then goto 900;
  status := ClServoPulse(9, 0, 12);
  if status <> -1 then goto 900;
  status := ClServoPulse(9, 2, 0);
  if status <> -1 then goto 900;
  clreport(0); halt;
900: if status < 0 then clreport(status) else clreport(1);
end.
