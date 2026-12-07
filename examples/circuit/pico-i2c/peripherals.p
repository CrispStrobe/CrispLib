(* SPDX-License-Identifier: MIT *)
program peripherals(output);
var status: integer;
function crisp_rp2040_i2c_circuit_init(scl, sda: integer): integer; extern;
function clcircuit(service, a, b, c, d: integer): integer; extern;

procedure check(actual, expected: integer);
begin
  if actual <> expected then begin
    writeln('I2C ERROR ', actual:1, ' EXPECTED ', expected:1);
    halt
  end
end;

begin
  check(crisp_rp2040_i2c_circuit_init(5, 4), 0);
  status := clcircuit(9, 5, 4, 32, 251);
  if status = -2 then begin
    writeln('I2C TIMEOUT');
    check(clcircuit(4, 5, 0, 0, 0), 0);
    status := clcircuit(9, 5, 4, 32, 251)
  end;
  if status = -2 then begin
    writeln('I2C HELD');
    halt
  end;
  check(status, 0);
  check(clcircuit(8, 5, 4, 32, 0), 251);
  check(clcircuit(8, 5, 4, 33, 0), -3);
  check(clcircuit(10, 5, 4, 39, 1), 0);
  check(clcircuit(13, 0, 0, 0, 0), 0);
  check(clcircuit(12, 67, 0, 0, 0), 0);
  check(clcircuit(12, 82, 0, 0, 0), 0);
  check(clcircuit(12, 73, 0, 0, 0), 0);
  check(clcircuit(12, 83, 0, 0, 0), 0);
  check(clcircuit(12, 80, 0, 0, 0), 0);
  check(clcircuit(11, 1, 0, 0, 0), 0);
  check(clcircuit(12, 79, 0, 0, 0), 0);
  check(clcircuit(12, 75, 0, 0, 0), 0);
  check(clcircuit(16, 5, 4, 0, 12), 0);
  check(clcircuit(14, 5, 4, 0, 0), 0);
  check(clcircuit(15, 0, 0, 0, 0), 12);
  check(clcircuit(17, 5, 4, 1, 0), 471);
  check(clcircuit(18, 5, 4, 97, 3072), 0);
  check(clcircuit(19, 5, 4, 97, 0), 3072);
  check(clcircuit(21, 644, 80, 255, 195), 0);
  check(clcircuit(20, 644, 80, 255, 0), 195);
  check(clcircuit(21, 644, 81, 255, 166), 0);
  check(clcircuit(20, 644, 81, 255, 0), 255);
  writeln('I2C OK')
end.
