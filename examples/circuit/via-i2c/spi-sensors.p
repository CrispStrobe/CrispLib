(* SPDX-License-Identifier: MIT *)
program peripherals;
function crisp_w65c22_i2c_circuit_init: integer; extern;
procedure via_report(status: integer); extern;
function clcircuit(service, a, b, c, d: integer): integer; extern;

procedure check(actual, expected: integer);
begin
  if actual <> expected then via_report(3)
end;

begin
  check(crisp_w65c22_i2c_circuit_init, 0);
  check(clcircuit(25, 0, 1, 0, 0), -1);
  check(clcircuit(22, 8, 9, 9, 127), -1);
  check(clcircuit(22, 8, 9, 14, 127), -1);
  check(clcircuit(22, 8, 9, 10, 127), 0);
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
  check(clcircuit(22, 8, 9, 11, 12), 0);
  check(clcircuit(25, 8, 1, 0, 0), -1);
  check(clcircuit(25, 0, 1, 0, 0), 512);
  check(clcircuit(25, 1, 1, 0, 0), 0);
  check(clcircuit(25, 2, 1, 0, 0), 1023);
  check(clcircuit(25, 3, 1, 0, 0), 767);
  check(clcircuit(25, 7, 1, 0, 0), 1023);
  check(clcircuit(25, 0, 0, 0, 0), 512);
  check(clcircuit(25, 1, 0, 0, 0), 0);
  check(clcircuit(28, 0, 0, 0, 0), -1);
  check(clcircuit(26, 14, 15, 35, 0), -3);
  check(clcircuit(26, 14, 15, 92, 0), 0);
  check(clcircuit(27, 14, 15, 92, 0), 0);
  check(clcircuit(28, 0, 0, 0, 0), 64);
  check(clcircuit(28, 1, 0, 0, 0), 156);
  check(clcircuit(27, 14, 15, 35, 0), -3);
  check(clcircuit(28, 0, 0, 0, 0), -1);
  check(clcircuit(29, 14, 15, 5, 0), -1);
  check(clcircuit(29, 14, 15, 0, 0), 3072);
  check(clcircuit(29, 14, 15, 1, 0), 3072);
  check(clcircuit(29, 14, 15, 2, 0), 32);
  check(clcircuit(29, 14, 15, 3, 0), 128);
  check(clcircuit(29, 14, 15, 4, 0), 3000);
  check(clcircuit(30, 14, 15, 61, 0), -3);
  check(clcircuit(30, 14, 15, 60, 0), 0);
  check(clcircuit(31, 1807, 60, 1024, 17), -1);
  check(clcircuit(31, 1807, 60, 380, 24), 0);
  check(clcircuit(31, 1807, 60, 381, 36), 0);
  check(clcircuit(31, 1807, 60, 382, 66), 0);
  check(clcircuit(31, 1807, 60, 383, 129), 0);
  check(clcircuit(31, 1807, 60, 1023, 165), 0);
  via_report(0)
end.
