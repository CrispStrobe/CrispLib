(* SPDX-License-Identifier: MIT *)
program gpio_motor;
var button: integer;
function clcircuit(service, a, b, c, d: integer): integer; extern;
procedure clstep(phase: integer); extern;
procedure clreport(status: integer); extern;

procedure check(actual, expected: integer);
var safe: integer;
begin
  if actual <> expected then begin
    safe := clcircuit(7, 6, 4, 5, 0);
    clreport(1)
  end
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
  check(clcircuit(3, 99, 0, 0, 0), -1);
  check(clcircuit(1, 9, 1, 0, 0), -1);
  check(clcircuit(1, 2, 3, 0, 0), -1);
  check(clcircuit(1, 2, 2, 0, 0), 0);
  check(clcircuit(2, 2, 1, 0, 0), -1);
  check(clcircuit(3, 2, 0, 0, 0), 1);
  check(clcircuit(1, 7, 1, 0, 0), 0);
  check(clcircuit(2, 7, 1, 0, 0), 0);
  check(clcircuit(3, 7, 0, 0, 0), 1);
  check(clcircuit(4, 10, 0, 0, 0), 0);
  check(clcircuit(2, 7, 0, 0, 0), 0);
  button := 1;
  clstep(1);
  wait_button(0);
  clstep(2);
  wait_button(1);
  clstep(3);
  check(clcircuit(6, 2, 25, 20, 1), -1);
  check(clcircuit(6, 7, 101, 20, 1), -1);
  check(clcircuit(6, 7, 25, 0, 1), -1);
  check(clcircuit(6, 7, 25, 20, 1639), -1);
  check(clcircuit(6, 7, 25, 20, 3), 0);
  check(clcircuit(6, 7, 0, 20, 1), 0);
  check(clcircuit(6, 7, 100, 20, 1), 0);
  check(clcircuit(3, 7, 0, 0, 0), 0);
  clstep(4);
  check(clcircuit(7, 6, 4, 5, 1), -1);
  check(clcircuit(1, 6, 1, 0, 0), 0);
  check(clcircuit(1, 4, 1, 0, 0), 0);
  check(clcircuit(1, 5, 1, 0, 0), 0);
  check(clcircuit(7, 6, 4, 4, 1), -1);
  check(clcircuit(7, 6, 4, 5, 1), 0);
  check(clcircuit(7, 6, 4, 5, 4), -1);
  check(clcircuit(4, 200, 0, 0, 0), 0);
  check(clcircuit(7, 6, 4, 5, 0), 0);
  check(clcircuit(4, 20, 0, 0, 0), 0);
  check(clcircuit(7, 6, 4, 5, 2), 0);
  check(clcircuit(4, 220, 0, 0, 0), 0);
  check(clcircuit(7, 6, 4, 5, 3), 0);
  check(clcircuit(4, 80, 0, 0, 0), 0);
  check(clcircuit(7, 6, 4, 5, 0), 0);
  check(clcircuit(3, 6, 0, 0, 0), 0);
  clstep(5);
  check(clcircuit(35, 3, 0, 4, 0), -1);
  check(clcircuit(35, 3, 2, 1639, 0), -1);
  check(clcircuit(35, 9, 2, 4, 0), -1);
  check(clcircuit(35, 3, 1, 5, 0), 0);
  check(clcircuit(35, 3, 2, 5, 0), 0);
  check(clcircuit(3, 3, 0, 0, 0), 0);
  clreport(0)
end.
