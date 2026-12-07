(* SPDX-License-Identifier: MIT *)
program peripherals;

(* clreport writes the UART result and parks the CPU. *)
procedure clreport(status: integer); extern;
function clcircuit(service, a, b, c, d: integer): integer; extern;

procedure check(actual, expected: integer);
begin
  if actual <> expected then clreport(1)
end;

begin
  check(clcircuit(25, 0, 1, 0, 0), -1);
  check(clcircuit(22, 2, 3, 19, 127), -1);
  check(clcircuit(22, 2, 3, 0, 127), -1);
  check(clcircuit(22, 2, 3, 5, 127), 0);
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
  check(clcircuit(22, 2, 3, 6, 4), 0);
  check(clcircuit(25, 8, 1, 0, 0), -1);
  check(clcircuit(25, 0, 1, 0, 0), 512);
  check(clcircuit(25, 1, 1, 0, 0), 0);
  check(clcircuit(25, 2, 1, 0, 0), 1023);
  check(clcircuit(25, 3, 1, 0, 0), 767);
  check(clcircuit(25, 7, 1, 0, 0), 1023);
  check(clcircuit(25, 0, 0, 0, 0), 512);
  check(clcircuit(25, 1, 0, 0, 0), 0);
  check(clcircuit(28, 0, 0, 0, 0), -1);
  check(clcircuit(26, 0, 1, 35, 0), -3);
  check(clcircuit(26, 0, 1, 92, 0), 0);
  check(clcircuit(27, 0, 1, 92, 0), 0);
  check(clcircuit(28, 0, 0, 0, 0), 64);
  check(clcircuit(28, 1, 0, 0, 0), 156);
  check(clcircuit(27, 0, 1, 35, 0), -3);
  check(clcircuit(28, 0, 0, 0, 0), -1);
  check(clcircuit(29, 0, 1, 5, 0), -1);
  check(clcircuit(29, 0, 1, 0, 0), 3072);
  check(clcircuit(29, 0, 1, 1, 0), 3072);
  check(clcircuit(29, 0, 1, 2, 0), 32);
  check(clcircuit(29, 0, 1, 3, 0), 128);
  check(clcircuit(29, 0, 1, 4, 0), 3000);
  check(clcircuit(30, 0, 1, 61, 0), -3);
  check(clcircuit(30, 0, 1, 60, 0), 0);
  check(clcircuit(31, 1, 60, 1024, 17), -1);
  check(clcircuit(31, 1, 60, 380, 24), 0);
  check(clcircuit(31, 1, 60, 381, 36), 0);
  check(clcircuit(31, 1, 60, 382, 66), 0);
  check(clcircuit(31, 1, 60, 383, 129), 0);
  check(clcircuit(31, 1, 60, 1023, 165), 0);
  clreport(0)
end.
