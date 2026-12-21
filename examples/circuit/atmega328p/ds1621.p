{ SPDX-License-Identifier: MIT }
{ Uno and Nano use A5 (19) for SCL and A4 (18) for SDA. Addresses are seven-bit values. }
{ The fixture is at -10.5 C. Read the result in half-degrees after conversion. }
program Sensor;
label 900, 999;
var result: integer;
procedure SensorReport(status: integer); extern;
function ClDs1621Start(scl, sda, address: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
function ClDs1621Sample(scl, sda, address: integer): integer; extern;
function ClDs1621HalfDegrees: integer; extern;
function ClDs1621Stop(scl, sda, address: integer): integer; extern;
begin
  result := ClDs1621Start(19, 18, 72);
  if result <> 0 then goto 900;
  result := ClDelayMs(1000);
  if result <> 0 then goto 900;
  result := ClDs1621Sample(19, 18, 72);
  if result <> 0 then goto 900;
  result := ClDs1621HalfDegrees;
  if result <> -21 then goto 900;
  result := ClDs1621Stop(19, 18, 72);
  if result <> 0 then goto 900;
  SensorReport(0);
  goto 999;
900: SensorReport(1);
999:
end.
