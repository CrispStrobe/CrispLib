{ SPDX-License-Identifier: MIT }
{ Uno and Nano use A5 (19) for SCL and A4 (18) for SDA. Addresses are seven-bit values. }
{ Set a running clock before midnight on 28 February 2024 and read the leap day. }
program Sensor;
label 900, 999;
var result: integer;
procedure SensorReport(status: integer); extern;
function ClDs1307Select(scl, sda: integer): integer; extern;
function ClDs1307SetDateTime(year, month, day, hour, minute, second: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
function ClDs1307Sample(scl, sda: integer): integer; extern;
function ClDs1307Field(field: integer): integer; extern;
function ClDs1307Halted: integer; extern;
begin
  result := ClDs1307Select(19, 18);
  if result <> 0 then goto 900;
  result := ClDs1307SetDateTime(2027, 2, 29, 0, 0, 0);
  if result <> -1 then goto 900;
  result := ClDs1307SetDateTime(2024, 2, 28, 23, 59, 59);
  if result <> 0 then goto 900;
  result := ClDelayMs(1000);
  if result <> 0 then goto 900;
  result := ClDs1307Sample(19, 18);
  if result <> 0 then goto 900;
  result := ClDs1307Field(4);
  if result <> 29 then goto 900;
  result := ClDs1307Field(2);
  if result <> 0 then goto 900;
  result := ClDs1307Halted;
  if result <> 0 then goto 900;
  SensorReport(0);
  goto 999;
900: SensorReport(1);
999:
end.
