{ SPDX-License-Identifier: MIT }
{ Uno and Nano use A5 (19) for SCL and A4 (18) for SDA. Addresses are seven-bit values. }
{ Read -10.50 C and 50.00 percent RH. The second address has no device. }
program Sensor;
label 900, 999;
var result: integer;
procedure SensorReport(status: integer); extern;
function ClSht3xSample(scl, sda, address: integer): integer; extern;
function ClSht3xCentidegrees: integer; extern;
function ClSht3xHundredthsRH: integer; extern;
begin
  result := ClSht3xSample(19, 18, 68);
  if result <> 0 then goto 900;
  result := ClSht3xCentidegrees;
  if result <> -1050 then goto 900;
  result := ClSht3xHundredthsRH;
  if result <> 5000 then goto 900;
  result := ClSht3xSample(19, 18, 69);
  if result <> -3 then goto 900;
  result := ClSht3xHundredthsRH;
  if result <> -1 then goto 900;
  SensorReport(0);
  goto 999;
900: SensorReport(1);
999:
end.
