{ SPDX-License-Identifier: MIT }
{ Pico and Pico 2 use GP5 for SCL and GP4 for SDA. Addresses are seven-bit values. }
{ Read signed X, Y and Z counts from one acceleration snapshot. }
program Sensor;
label 900, 999;
var result: integer;
procedure clreport(status: integer); extern;
function crisp_rp2040_i2c_circuit_init(scl, sda: integer): integer; extern;
function ClAdxl345Begin(scl, sda, address: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
function ClAdxl345Sample(scl, sda, address: integer): integer; extern;
function ClAdxl345Axis(axis: integer): integer; extern;
begin
  result := crisp_rp2040_i2c_circuit_init(5, 4);
  if result <> 0 then goto 900;
  result := ClAdxl345Begin(5, 4, 83);
  if result <> 0 then goto 900;
  result := ClDelayMs(10);
  if result <> 0 then goto 900;
  result := ClAdxl345Sample(5, 4, 83);
  if result <> 0 then goto 900;
  result := ClAdxl345Axis(0);
  if result <> 64 then goto 900;
  result := ClAdxl345Axis(1);
  if result <> -128 then goto 900;
  result := ClAdxl345Axis(2);
  if result <> 256 then goto 900;
  clreport(0);
  goto 999;
900: clreport(1);
999:
end.
