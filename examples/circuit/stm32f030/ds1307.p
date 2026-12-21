{ SPDX-License-Identifier: MIT }
{ STM32F030 and STM32G030 use PA0 for SCL and PA1 for SDA. Addresses are seven-bit values. }
{ Set 29 February 2024 at 12:34:56 and read back the running clock. }
program Sensor;
label 900, 999;
var result: integer;
procedure clreport(status: integer); extern;
function ClDs1307Select(scl, sda: integer): integer; extern;
function ClDs1307SetDateTime(year, month, day, hour, minute, second: integer): integer; extern;
function ClDs1307Sample(scl, sda: integer): integer; extern;
function ClDs1307Field(field: integer): integer; extern;
function ClDs1307Halted: integer; extern;
begin
  result := ClDs1307Select(0, 1);
  if result <> 0 then goto 900;
  result := ClDs1307SetDateTime(2027, 2, 29, 0, 0, 0);
  if result <> -1 then goto 900;
  result := ClDs1307SetDateTime(2024, 2, 29, 12, 34, 56);
  if result <> 0 then goto 900;
  result := ClDs1307Sample(0, 1);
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
