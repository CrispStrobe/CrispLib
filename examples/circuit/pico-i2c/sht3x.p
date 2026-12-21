{ SPDX-License-Identifier: MIT }
{ Pico and Pico 2 use GP5 for SCL and GP4 for SDA. Addresses are seven-bit values. }
{ Read -10.50 C and 50.00 percent RH. The second address has no device. }
program Sensor;
label 900, 999;
var result: integer;
procedure clreport(status: integer); extern;
function crisp_rp2040_i2c_circuit_init(scl, sda: integer): integer; extern;
function ClSht3xSample(scl, sda, address: integer): integer; extern;
function ClSht3xCentidegrees: integer; extern;
function ClSht3xHundredthsRH: integer; extern;
begin
  result := crisp_rp2040_i2c_circuit_init(5, 4);
  if result <> 0 then goto 900;
  result := ClSht3xSample(5, 4, 68);
  if result <> 0 then goto 900;
  result := ClSht3xCentidegrees;
  if result <> -1050 then goto 900;
  result := ClSht3xHundredthsRH;
  if result <> 5000 then goto 900;
  result := ClSht3xSample(5, 4, 69);
  if result <> -3 then goto 900;
  result := ClSht3xHundredthsRH;
  if result <> -1 then goto 900;
  clreport(0);
  goto 999;
900: clreport(1);
999:
end.
