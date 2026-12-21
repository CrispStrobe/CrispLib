{ SPDX-License-Identifier: MIT }
{ Pin arguments 0 and 1 map to STM32 PA0/PA1 or micro:bit V2 P0/P1. Addresses are seven-bit values. }
{ The fixture is at -10.5 C. Wait and retry only when the thermometer reports conversion is pending (-8). }
program Sensor;
label 900, 999;
var result: integer;
procedure clreport(status: integer); extern;
function ClDs1621Start(scl, sda, address: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
function ClDs1621Sample(scl, sda, address: integer): integer; extern;
function ClDs1621HalfDegrees: integer; extern;
function ClDs1621Stop(scl, sda, address: integer): integer; extern;
begin
  result := ClDs1621Start(0, 1, 72);
  if result <> 0 then goto 900;
  result := ClDs1621Sample(0, 1, 72);
  if result = -8 then begin
    result := ClDelayMs(1000);
    if result <> 0 then goto 900;
    result := ClDs1621Sample(0, 1, 72)
  end;
  if result <> 0 then goto 900;
  result := ClDs1621HalfDegrees;
  if result <> -21 then goto 900;
  result := ClDs1621Stop(0, 1, 72);
  if result <> 0 then goto 900;
  clreport(0);
  goto 999;
900: clreport(1);
999:
end.
