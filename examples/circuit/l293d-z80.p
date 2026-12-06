(* SPDX-License-Identifier: MIT *)
program motor(output);
label 100;
var status: integer;
function crisp_z80_motor(command: integer): integer; extern;
procedure crisp_z80_wait(milliseconds: integer); extern;
begin
  status := crisp_z80_motor(1);
  if status <> 0 then goto 100;
  crisp_z80_wait(200);
  status := crisp_z80_motor(0);
  if status <> 0 then goto 100;
  crisp_z80_wait(20);
  status := crisp_z80_motor(2);
  if status <> 0 then goto 100;
  crisp_z80_wait(220);
  status := crisp_z80_motor(3);
  if status <> 0 then goto 100;
  crisp_z80_wait(80);
  status := crisp_z80_motor(0);
100:
  if status = 0 then writeln('MOTOR OK')
  else writeln('MOTOR ERROR ', status:1)
end.
