(* SPDX-License-Identifier: MIT *)
program sensors;
function crisp_w65c22_i2c_circuit_init: integer; extern;
function clcircuit(service, a, b, c, d: integer): integer; extern;
procedure via_sensor_report(status: integer); extern;

procedure check(actual, expected: integer);
begin
  if actual <> expected then begin
    if (actual < 0) and (clcircuit(38, 0, 0, 0, 0) = -1) then
      via_sensor_report(actual);
    via_sensor_report(1)
  end
end;

begin
  check(crisp_w65c22_i2c_circuit_init, 0);
  check(clcircuit(38, 0, 0, 0, 0), -1);
  check(clcircuit(36, 1807, 41, 1, 0), 0);
  check(clcircuit(37, 1807, 41, 1, 0), 0);
  check(clcircuit(38, 0, 0, 0, 0), 80);
  check(clcircuit(38, 0, 1, 0, 0), 195);
  check(clcircuit(38, 1, 0, 0, 0), 0);
  check(clcircuit(38, 1, 1, 0, 0), 1);
  check(clcircuit(38, 2, 0, 0, 0), 11);
  check(clcircuit(38, 2, 1, 0, 0), 118);
  check(clcircuit(38, 3, 0, 0, 0), 255);
  check(clcircuit(38, 3, 1, 0, 0), 255);
  check(clcircuit(38, 4, 0, 0, 0), -1);
  check(clcircuit(36, 1807, 64, 2, 0), 0);
  check(clcircuit(37, 1807, 64, 2, 0), 0);
  check(clcircuit(38, 0, 0, 0, 0), 30);
  check(clcircuit(38, 0, 1, 0, 0), 251);
  check(clcircuit(38, 1, 0, 0, 0), 130);
  check(clcircuit(38, 1, 1, 0, 0), 37);
  check(clcircuit(38, 2, 0, 0, 0), -1);
  check(clcircuit(36, 1807, 104, 3, 0), 0);
  check(clcircuit(37, 1807, 104, 3, 0), 0);
  check(clcircuit(38, 0, 0, 0, 0), 0);
  check(clcircuit(38, 0, 1, 0, 0), 16);
  check(clcircuit(38, 1, 0, 0, 0), 0);
  check(clcircuit(38, 1, 1, 0, 0), 224);
  check(clcircuit(38, 2, 0, 0, 0), 0);
  check(clcircuit(38, 2, 1, 0, 0), 64);
  check(clcircuit(38, 3, 0, 0, 0), 176);
  check(clcircuit(38, 3, 1, 0, 0), 79);
  check(clcircuit(38, 4, 0, 0, 0), 196);
  check(clcircuit(38, 4, 1, 0, 0), 245);
  check(clcircuit(38, 5, 0, 0, 0), 150);
  check(clcircuit(38, 5, 1, 0, 0), 25);
  check(clcircuit(38, 6, 0, 0, 0), 0);
  check(clcircuit(38, 6, 1, 0, 0), 0);
  check(clcircuit(38, 7, 0, 0, 0), -1);
  check(clcircuit(36, 1807, 16, 4, 0), 0);
  check(clcircuit(37, 1807, 16, 4, 0), 0);
  check(clcircuit(38, 0, 0, 0, 0), 64);
  check(clcircuit(38, 0, 1, 0, 0), 156);
  check(clcircuit(38, 1, 0, 0, 0), 0);
  check(clcircuit(38, 1, 1, 0, 0), 100);
  check(clcircuit(38, 2, 0, 0, 0), -1);
  check(clcircuit(37, 1807, 88, 5, 0), 0);
  check(clcircuit(38, 0, 0, 0, 0), 0);
  check(clcircuit(38, 0, 1, 0, 0), 38);
  check(clcircuit(38, 1, 0, 0, 0), 0);
  check(clcircuit(38, 1, 1, 0, 0), 26);
  check(clcircuit(38, 2, 0, 0, 0), -1);
  check(clcircuit(37, 1807, 105, 3, 0), -3);
  check(clcircuit(38, 0, 0, 0, 0), -1);
  check(clcircuit(37, 1807, 41, 3, 0), -1);
  check(clcircuit(37, 1808, 41, 1, 0), -1);
  check(clcircuit(38, 0, 2, 0, 0), -1);
  via_sensor_report(0)
end.
