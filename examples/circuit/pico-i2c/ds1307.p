{ SPDX-License-Identifier: MIT }
{ Pico and Pico 2 use GP5 for SCL and GP4 for SDA. Addresses are seven-bit values. }
{ Set 29 February 2024 at 12:34:56 and read back the running clock. }
program Sensor;
label 900, 999;
var result: integer;
procedure clreport(status: integer); extern;
function crisp_rp2040_i2c_circuit_init(scl, sda: integer): integer; extern;
function ClDs1307Select(scl, sda: integer): integer; extern;
function ClDs1307SetDateTime(year, month, day, hour, minute, second: integer): integer; extern;
function ClDs1307Sample(scl, sda: integer): integer; extern;
function ClDs1307Field(field: integer): integer; extern;
function ClDs1307Halted: integer; extern;
begin
  result := crisp_rp2040_i2c_circuit_init(5, 4);
  if result <> 0 then goto 900;
  result := ClDs1307Select(5, 4);
  if result <> 0 then goto 900;
  result := ClDs1307SetDateTime(2027, 2, 29, 0, 0, 0);
  if result <> -1 then goto 900;
  result := ClDs1307SetDateTime(2024, 2, 29, 12, 34, 56);
  if result <> 0 then goto 900;
  result := ClDs1307Sample(5, 4);
  if result <> 0 then goto 900;
  result := ClDs1307Field(4);
  if result <> 29 then goto 900;
  result := ClDs1307Field(2);
  if result <> 12 then goto 900;
  result := ClDs1307Halted;
  if result <> 0 then goto 900;
  clreport(0);
  goto 999;
900: clreport(1);
999:
end.
