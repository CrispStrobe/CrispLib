(* SPDX-License-Identifier: MIT *)
program gpbench(output);
var step, button: integer;
function crisp_rp2040_circuit_init: integer; extern;
function clcircuit(service, a, b, c, d: integer): integer; extern;

procedure check(actual, expected: integer);
begin
  step := step + 1;
  if actual <> expected then begin
    writeln('GPIO ERROR STEP ', step:1, ': ', actual:1, ' EXPECTED ', expected:1);
    halt
  end
end;

begin
  step := 0;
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
  writeln('PRESS');
  check(clcircuit(4, 4, 0, 0, 0), 0);
  button := clcircuit(5, button, clcircuit(3, 2, 0, 0, 0), 3, 0);
  check(button, 3);
  check(clcircuit(4, 4, 0, 0, 0), 0);
  button := clcircuit(5, button, clcircuit(3, 2, 0, 0, 0), 3, 0);
  check(button, 1);
  check(clcircuit(4, 4, 0, 0, 0), 0);
  button := clcircuit(5, button, clcircuit(3, 2, 0, 0, 0), 3, 0);
  check(button, 3);
  check(clcircuit(4, 4, 0, 0, 0), 0);
  button := clcircuit(5, button, clcircuit(3, 2, 0, 0, 0), 3, 0);
  check(button, 5);
  check(clcircuit(4, 4, 0, 0, 0), 0);
  button := clcircuit(5, button, clcircuit(3, 2, 0, 0, 0), 3, 0);
  check(button, 0);
  writeln('RELEASE');
  check(clcircuit(4, 4, 0, 0, 0), 0);
  button := clcircuit(5, button, clcircuit(3, 2, 0, 0, 0), 3, 0);
  check(button, 2);
  check(clcircuit(4, 4, 0, 0, 0), 0);
  button := clcircuit(5, button, clcircuit(3, 2, 0, 0, 0), 3, 0);
  check(button, 4);
  check(clcircuit(4, 4, 0, 0, 0), 0);
  button := clcircuit(5, button, clcircuit(3, 2, 0, 0, 0), 3, 0);
  check(button, 1);
  writeln('PWM');
  check(clcircuit(6, 2, 25, 20, 1), -1);
  check(clcircuit(6, 13, 101, 20, 1), -1);
  check(clcircuit(6, 13, 25, 0, 1), -1);
  check(clcircuit(6, 13, 25, 20, 1639), -1);
  check(clcircuit(6, 13, 25, 20, 3), 0);
  check(clcircuit(6, 13, 0, 20, 1), 0);
  check(clcircuit(6, 13, 100, 20, 1), 0);
  check(clcircuit(3, 13, 0, 0, 0), 0);
  writeln('MOTOR');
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
  writeln('GPIO OK')
end.
