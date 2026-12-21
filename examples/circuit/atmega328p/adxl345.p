{ SPDX-License-Identifier: MIT }
{ Uno and Nano use A5 (19) for SCL and A4 (18) for SDA. Addresses are seven-bit values. }
{ Read signed X, Y and Z counts from one acceleration snapshot. }
program Sensor;
label 900, 999;
var result: integer;
procedure SensorReport(status: integer); extern;
function ClAdxl345Begin(scl, sda, address: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
function ClAdxl345Sample(scl, sda, address: integer): integer; extern;
function ClAdxl345Axis(axis: integer): integer; extern;
begin
  result := ClAdxl345Begin(19, 18, 83);
  if result <> 0 then goto 900;
  result := ClDelayMs(10);
  if result <> 0 then goto 900;
  result := ClAdxl345Sample(19, 18, 83);
  if result <> 0 then goto 900;
  result := ClAdxl345Axis(0);
  if result <> 64 then goto 900;
  result := ClAdxl345Axis(1);
  if result <> -128 then goto 900;
  result := ClAdxl345Axis(2);
  if result <> 256 then goto 900;
  SensorReport(0);
  goto 999;
900: SensorReport(1);
999:
end.
