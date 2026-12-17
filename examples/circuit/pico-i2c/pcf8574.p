{ SPDX-License-Identifier: MIT }
{ A 1 releases the pin for input. A 0 drives the pin low. Read back the levels at the pins. }
program Peripheral(output);
label 900;
function crisp_rp2040_i2c_circuit_init(scl, sda: integer): integer; extern;
procedure clreport(status: integer); extern;
function ClPcf8574Write(a, b, c, d: integer): integer; extern;
function ClPcf8574Read(a, b, c: integer): integer; extern;
begin
  if crisp_rp2040_i2c_circuit_init(5, 4) <> 0 then goto 900;
  if ClPcf8574Write(5, 4, 32, 251) <> 0 then goto 900;
  if ClPcf8574Read(5, 4, 32) <> 250 then goto 900;
  if ClPcf8574Read(5, 4, 33) <> -3 then goto 900;
  clreport(0);
900: clreport(1)
end.
