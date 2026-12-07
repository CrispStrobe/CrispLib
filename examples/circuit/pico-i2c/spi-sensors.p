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
  check(clcircuit(25, 0, 1, 0, 0), -1);
  check(clcircuit(22, 18, 19, 19, 127), -1);
  check(clcircuit(22, 18, 19, 5, 127), -1);
  check(clcircuit(22, 18, 19, 17, 127), 0);
  check(clcircuit(25, 0, 1, 0, 0), -1);
  check(clcircuit(23, 16, 0, 0, 0), -1);
  check(clcircuit(23, 7, 0, 0, 0), 0);
  check(clcircuit(24, 11, 8, 0, 0), -1);
  check(clcircuit(24, 15, 1, 0, 0), 0);
  check(clcircuit(24, 15, 0, 0, 0), 0);
  check(clcircuit(24, 1, 129, 0, 0), 0);
  check(clcircuit(24, 2, 66, 0, 0), 0);
  check(clcircuit(24, 3, 36, 0, 0), 0);
  check(clcircuit(24, 4, 24, 0, 0), 0);
  check(clcircuit(24, 5, 24, 0, 0), 0);
  check(clcircuit(24, 6, 36, 0, 0), 0);
  check(clcircuit(24, 7, 66, 0, 0), 0);
  check(clcircuit(24, 8, 129, 0, 0), 0);
  check(clcircuit(22, 18, 19, 20, 16), 0);
  check(clcircuit(25, 8, 1, 0, 0), -1);
  check(clcircuit(25, 0, 1, 0, 0), 512);
  check(clcircuit(25, 1, 1, 0, 0), 0);
  check(clcircuit(25, 2, 1, 0, 0), 1023);
  check(clcircuit(25, 3, 1, 0, 0), 767);
  check(clcircuit(25, 7, 1, 0, 0), 1023);
  check(clcircuit(25, 0, 0, 0, 0), 512);
  check(clcircuit(25, 1, 0, 0, 0), 0);
  check(clcircuit(28, 0, 0, 0, 0), -1);
  check(clcircuit(26, 5, 4, 35, 0), -3);
  check(clcircuit(26, 5, 4, 92, 0), 0);
  check(clcircuit(27, 5, 4, 92, 0), 0);
  check(clcircuit(28, 0, 0, 0, 0), 64);
  check(clcircuit(28, 1, 0, 0, 0), 156);
  check(clcircuit(27, 5, 4, 35, 0), -3);
  check(clcircuit(28, 0, 0, 0, 0), -1);
  check(clcircuit(29, 5, 4, 5, 0), -1);
  check(clcircuit(29, 5, 4, 0, 0), 3072);
  check(clcircuit(29, 5, 4, 1, 0), 3072);
  check(clcircuit(29, 5, 4, 2, 0), 32);
  check(clcircuit(29, 5, 4, 3, 0), 128);
  check(clcircuit(29, 5, 4, 4, 0), 3000);
  check(clcircuit(30, 5, 4, 61, 0), -3);
  check(clcircuit(30, 5, 4, 60, 0), 0);
  check(clcircuit(31, 644, 60, 1024, 17), -1);
  check(clcircuit(31, 644, 60, 380, 24), 0);
  check(clcircuit(31, 644, 60, 381, 36), 0);
  check(clcircuit(31, 644, 60, 382, 66), 0);
  check(clcircuit(31, 644, 60, 383, 129), 0);
  check(clcircuit(31, 644, 60, 1023, 165), 0);
  writeln('BUS OK')
end.
