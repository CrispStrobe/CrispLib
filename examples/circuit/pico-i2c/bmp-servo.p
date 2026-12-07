(* SPDX-License-Identifier: MIT *)
program peripherals(output);
var step: integer;
function crisp_rp2040_i2c_circuit_init(scl, sda: integer): integer; extern;
function clcircuit(service, a, b, c, d: integer): integer; extern;

procedure check(actual, expected: integer);
begin
  step := step + 1;
  if actual <> expected then begin
    writeln('BUS ERROR STEP ', step:1, ': ', actual:1, ' EXPECTED ', expected:1);
    halt
  end
end;

begin
  step := 0;
  check(crisp_rp2040_i2c_circuit_init(5, 4), 0);
  check(clcircuit(34, 0, 0, 0, 0), -1);
  check(clcircuit(32, 5, 4, 118, 0), -3);
  check(clcircuit(32, 5, 4, 119, 0), 0);
  check(clcircuit(33, 5, 4, 119, 0), 0);
  check(clcircuit(34, 0, 0, 0, 0), 2750);
  check(clcircuit(34, 1, 0, 0, 0), 9876);
  check(clcircuit(33, 5, 4, 118, 0), -3);
  check(clcircuit(34, 1, 0, 0, 0), -1);
  check(clcircuit(35, 5, 1, 1, 0), -1);
  check(clcircuit(35, 9, 0, 1, 0), -1);
  check(clcircuit(35, 9, 2, 0, 0), -1);
  check(clcircuit(35, 9, 2, 1639, 0), -1);
  check(clcircuit(35, 9, 1, 6, 0), 0);
  check(clcircuit(35, 9, 2, 12, 0), 0);
  writeln('BUS OK')
end.
