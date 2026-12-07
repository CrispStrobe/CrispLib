(* SPDX-License-Identifier: MIT *)
program peripherals;
var status: integer;
function crisp_w65c22_i2c_circuit_init: integer; extern;
function clcircuit(service, a, b, c, d: integer): integer; extern;
procedure via_report(code: integer); extern;

procedure check(actual, expected: integer);
begin
  if actual <> expected then via_report(3)
end;

begin
  check(crisp_w65c22_i2c_circuit_init, 0);
  status := clcircuit(9, 14, 15, 32, 251);
  if status = -2 then begin
    via_report(1);
    check(clcircuit(4, 5, 0, 0, 0), 0);
    status := clcircuit(9, 14, 15, 32, 251)
  end;
  if status = -2 then via_report(2);
  check(status, 0);
  check(clcircuit(8, 14, 15, 32, 0), 251);
  check(clcircuit(8, 14, 15, 33, 0), -3);
  check(clcircuit(10, 14, 15, 39, 1), 0);
  check(clcircuit(13, 0, 0, 0, 0), 0);
  check(clcircuit(12, 67, 0, 0, 0), 0);
  check(clcircuit(12, 82, 0, 0, 0), 0);
  check(clcircuit(12, 73, 0, 0, 0), 0);
  check(clcircuit(12, 83, 0, 0, 0), 0);
  check(clcircuit(12, 80, 0, 0, 0), 0);
  check(clcircuit(11, 1, 0, 0, 0), 0);
  check(clcircuit(12, 79, 0, 0, 0), 0);
  check(clcircuit(12, 75, 0, 0, 0), 0);
  check(clcircuit(16, 14, 15, 1, 12), 0);
  check(clcircuit(14, 14, 15, 0, 0), 0);
  check(clcircuit(15, 1, 0, 0, 0), 12);
  check(clcircuit(17, 14, 15, 1, 0), 471);
  check(clcircuit(18, 14, 15, 97, 3072), 0);
  check(clcircuit(19, 14, 15, 97, 0), 3072);
  check(clcircuit(21, 1807, 80, 255, 195), 0);
  check(clcircuit(20, 1807, 80, 255, 0), 195);
  check(clcircuit(21, 1807, 81, 255, 166), 0);
  check(clcircuit(20, 1807, 81, 255, 0), 255);
  via_report(0)
end.
