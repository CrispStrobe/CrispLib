{ SPDX-License-Identifier: MIT }
{ Pin arguments 0 and 1 map to STM32 PA0/PA1 or micro:bit V2 P0/P1. Addresses are seven-bit values. }
{ Set GPA0 high, leave GPA1 pulled up, then clear GPA0 and read the port. }
program Sensor;
label 900, 999;
var result: integer;
procedure clreport(status: integer); extern;
function ClMcp23017WritePort(scl, sda, address, port, levels: integer): integer; extern;
function ClMcp23017ConfigurePort(scl, sda, address, port, directionmask, pullupmask: integer): integer; extern;
function ClMcp23017ReadPort(scl, sda, address, port: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
begin
  result := ClMcp23017WritePort(0, 1, 32, 0, 1);
  if result <> 0 then goto 900;
  result := ClMcp23017ConfigurePort(0, 1, 32, 0, 254, 2);
  if result <> 0 then goto 900;
  { Let the weak pull-up settle before reading GPA1. }
  result := ClDelayMs(2);
  if result <> 0 then goto 900;
  result := ClMcp23017ReadPort(0, 1, 32, 0);
  if result <> 3 then goto 900;
  result := ClMcp23017WritePort(0, 1, 32, 0, 0);
  if result <> 0 then goto 900;
  result := ClMcp23017ReadPort(0, 1, 32, 0);
  if result <> 2 then goto 900;
  clreport(0);
  goto 999;
900: clreport(1);
999:
end.
