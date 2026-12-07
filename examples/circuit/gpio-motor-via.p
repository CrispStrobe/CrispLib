(* SPDX-License-Identifier: MIT *)
program viabench(output);
var tick, sample, step, released: integer;
function crisp_w65c22_circuit_init: integer; extern;
function clcircuit(service, a, b, c, d: integer): integer; extern;

procedure check(actual, expected: integer);
begin
  step := step + 1;
  if actual <> expected then begin
    released := clcircuit(7, 10, 9, 8, 0);
    writeln('VIA ERROR ', step:1, ': ', actual:1, ' EXPECTED ', expected:1);
    halt
  end
end;

begin
  step := 0;
  tick := 1;
  check(crisp_w65c22_circuit_init, 0);
  check(clcircuit(3, 23, 0, 0, 0), -1);
  check(clcircuit(1, 13, 2, 0, 0), -1);
  check(clcircuit(1, 13, 0, 0, 0), 0);
  check(clcircuit(3, 13, 0, 0, 0), 1);
  check(clcircuit(1, 11, 1, 0, 0), 0);
  check(clcircuit(2, 11, 1, 0, 0), 0);
  check(clcircuit(3, 11, 0, 0, 0), 1);
  check(clcircuit(4, 20, 0, 0, 0), 0);
  check(clcircuit(2, 11, 0, 0, 0), 0);
  check(clcircuit(1, 12, 1, 0, 0), 0);
  check(clcircuit(2, 12, 1, 0, 0), 0);
  check(clcircuit(4, 30, 0, 0, 0), 0);
  sample := clcircuit(3, 13, 0, 0, 0);
  check(sample, 0);
  tick := clcircuit(5, tick, sample, 3, 0);
  check(tick, 3);
  check(clcircuit(4, 20, 0, 0, 0), 0);
  sample := clcircuit(3, 13, 0, 0, 0);
  check(sample, 0);
  tick := clcircuit(5, tick, sample, 3, 0);
  check(tick, 5);
  check(clcircuit(4, 20, 0, 0, 0), 0);
  sample := clcircuit(3, 13, 0, 0, 0);
  check(sample, 0);
  tick := clcircuit(5, tick, sample, 3, 0);
  check(tick, 0);
  check(clcircuit(2, 12, 0, 0, 0), 0);
  check(clcircuit(4, 30, 0, 0, 0), 0);
  sample := clcircuit(3, 13, 0, 0, 0);
  check(sample, 1);
  tick := clcircuit(5, tick, sample, 3, 0);
  check(tick, 2);
  check(clcircuit(4, 20, 0, 0, 0), 0);
  sample := clcircuit(3, 13, 0, 0, 0);
  check(sample, 1);
  tick := clcircuit(5, tick, sample, 3, 0);
  check(tick, 4);
  check(clcircuit(4, 20, 0, 0, 0), 0);
  sample := clcircuit(3, 13, 0, 0, 0);
  check(sample, 1);
  tick := clcircuit(5, tick, sample, 3, 0);
  check(tick, 1);
  check(clcircuit(6, 13, 25, 80, 3), -1);
  check(clcircuit(6, 11, 25, 80, 3), 0);
  check(clcircuit(6, 11, 0, 20, 1), 0);
  check(clcircuit(6, 11, 100, 20, 2), 0);
  check(clcircuit(3, 11, 0, 0, 0), 0);
  check(clcircuit(7, 10, 9, 8, 1), -1);
  check(clcircuit(1, 10, 1, 0, 0), 0);
  check(clcircuit(1, 9, 1, 0, 0), 0);
  check(clcircuit(1, 8, 1, 0, 0), 0);
  check(clcircuit(7, 10, 9, 9, 1), -1);
  check(clcircuit(7, 10, 9, 8, 1), 0);
  check(clcircuit(7, 10, 9, 8, 4), -1);
  check(clcircuit(4, 200, 0, 0, 0), 0);
  check(clcircuit(7, 10, 9, 8, 0), 0);
  check(clcircuit(4, 20, 0, 0, 0), 0);
  check(clcircuit(7, 10, 9, 8, 2), 0);
  check(clcircuit(4, 220, 0, 0, 0), 0);
  check(clcircuit(7, 10, 9, 8, 3), 0);
  check(clcircuit(4, 80, 0, 0, 0), 0);
  check(clcircuit(7, 10, 9, 8, 0), 0);
  check(clcircuit(3, 10, 0, 0, 0), 0);
  writeln('VIA OK')
end.
