(* SPDX-License-Identifier: MIT *)
program gpbench(output);
var button: integer;
function crisp_rp2040_circuit_init: integer; extern;
function clcircuit(service, a, b, c, d: integer): integer; extern;

procedure clstep(phase: integer); extern;
procedure clreport(status: integer); extern;

procedure check(actual, expected: integer);
begin
  if actual <> expected then clreport(1)
end;

procedure wait_button(wanted: integer);
begin
  repeat
    check(clcircuit(4, 4, 0, 0, 0), 0);
    button := clcircuit(5, button, clcircuit(3, 2, 0, 0, 0), 3, 0);
    if button < 0 then check(button, 0)
  until button = wanted
end;

begin
  check(crisp_rp2040_circuit_init, 0);
  button := 1;
  check(clcircuit(3, 99, 0, 0, 0), -1);
  check(clcircuit(1, 0, 1, 0, 0), -1);
  check(clcircuit(1, 23, 1, 0, 0), -1);
  check(clcircuit(1, 2, 3, 0, 0), -1);
  check(clcircuit(1, 2, 2, 0, 0), 0);
  check(clcircuit(2, 2, 1, 0, 0), -1);
  check(clcircuit(3, 2, 0, 0, 0), 1);
  check(clcircuit(1, 13, 1, 0, 0), 0);
  check(clcircuit(2, 13, 1, 0, 0), 0);
  check(clcircuit(3, 13, 0, 0, 0), 1);
  check(clcircuit(4, 10, 0, 0, 0), 0);
  check(clcircuit(2, 13, 0, 0, 0), 0);
  clstep(1);
  wait_button(0);
  clstep(2);
  wait_button(1);
  clstep(3);
  check(clcircuit(6, 2, 25, 20, 1), -1);
  check(clcircuit(6, 13, 101, 20, 1), -1);
  check(clcircuit(6, 13, 25, 0, 1), -1);
  check(clcircuit(6, 13, 25, 20, 1639), -1);
  check(clcircuit(6, 13, 25, 20, 3), 0);
  check(clcircuit(6, 13, 0, 20, 1), 0);
  check(clcircuit(6, 13, 100, 20, 1), 0);
  check(clcircuit(3, 13, 0, 0, 0), 0);
  clstep(4);
  check(clcircuit(7, 9, 4, 5, 1), -1);
  check(clcircuit(1, 9, 1, 0, 0), 0);
  check(clcircuit(1, 4, 1, 0, 0), 0);
  check(clcircuit(1, 5, 1, 0, 0), 0);
  check(clcircuit(7, 9, 4, 4, 1), -1);
  check(clcircuit(7, 9, 4, 5, 1), 0);
  check(clcircuit(7, 9, 4, 5, 4), -1);
  check(clcircuit(4, 200, 0, 0, 0), 0);
  check(clcircuit(7, 9, 4, 5, 0), 0);
  check(clcircuit(4, 20, 0, 0, 0), 0);
  check(clcircuit(7, 9, 4, 5, 2), 0);
  check(clcircuit(4, 220, 0, 0, 0), 0);
  check(clcircuit(7, 9, 4, 5, 3), 0);
  check(clcircuit(4, 80, 0, 0, 0), 0);
  check(clcircuit(7, 9, 4, 5, 0), 0);
  check(clcircuit(3, 9, 0, 0, 0), 0);
  clreport(0)
end.
