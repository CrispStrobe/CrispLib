(* SPDX-License-Identifier: MIT *)
program peripherals;
var status: integer;
function clcircuit(service, a, b, c, d: integer): integer; extern;
procedure clreport(code: integer); extern;

procedure check(actual, expected: integer);
begin
  if actual <> expected then clreport(1)
end;

begin
  status := clcircuit(9, 0, 1, 32, 251);
  if status = -2 then begin
    check(clcircuit(4, 5, 0, 0, 0), 0);
    status := clcircuit(9, 0, 1, 32, 251)
  end;
  if status = -2 then clreport(2);
  check(status, 0);
  check(clcircuit(8, 0, 1, 32, 0), 251);
  check(clcircuit(8, 0, 1, 33, 0), -3);
  check(clcircuit(10, 0, 1, 39, 1), 0);
  check(clcircuit(13, 0, 0, 0, 0), 0);
  check(clcircuit(12, ord('C'), 0, 0, 0), 0);
  check(clcircuit(12, ord('R'), 0, 0, 0), 0);
  check(clcircuit(12, ord('I'), 0, 0, 0), 0);
  check(clcircuit(12, ord('S'), 0, 0, 0), 0);
  check(clcircuit(12, ord('P'), 0, 0, 0), 0);
  check(clcircuit(11, 1, 2, 0, 0), 0);
  check(clcircuit(12, ord('O'), 0, 0, 0), 0);
  check(clcircuit(12, ord('K'), 0, 0, 0), 0);
  check(clcircuit(16, 0, 1, 0, 12), 0);
  check(clcircuit(14, 0, 1, 0, 0), 0);
  check(clcircuit(15, 0, 0, 0, 0), 12);
  check(clcircuit(17, 0, 1, 1, 0), 471);
  check(clcircuit(18, 0, 1, 97, 3072), 0);
  check(clcircuit(19, 0, 1, 97, 0), 3072);
  check(clcircuit(21, 1, 80, 255, 195), 0);
  check(clcircuit(20, 1, 80, 255, 0), 195);
  check(clcircuit(21, 1, 81, 255, 166), 0);
  check(clcircuit(20, 1, 81, 255, 0), 255);
  clreport(0)
end.
