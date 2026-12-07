(* SPDX-License-Identifier: MIT *)
program motor(output);
label 100;
var status: integer;
function crisp_pico_init: integer; extern;
function crisp_pico_motor(command: integer): integer; extern;
procedure crisp_pico_wait(milliseconds: integer); extern;
procedure crisp_pico_done; extern;
begin
  status := crisp_pico_init;
  if status <> 0 then goto 100;
  status := crisp_pico_motor(1);
  if status <> 0 then goto 100;
  crisp_pico_wait(200);
  status := crisp_pico_motor(0);
  if status <> 0 then goto 100;
  crisp_pico_wait(20);
  status := crisp_pico_motor(2);
  if status <> 0 then goto 100;
  crisp_pico_wait(220);
  status := crisp_pico_motor(3);
  if status <> 0 then goto 100;
  crisp_pico_wait(80);
  status := crisp_pico_motor(0);
  if status = 0 then crisp_pico_done;
100:
  if status <> 0 then halt
end.
