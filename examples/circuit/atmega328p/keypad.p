{ SPDX-License-Identifier: MIT }
{ Read the held 4×4 keypad key and scan it again. }
program Peripheral(output);
label 900, 999;
var status: integer;
procedure BusOk; extern;
procedure BusError; extern;
function ClKeypad4Scan(a, b: integer): integer; extern;
function ClDelayMs(a: integer): integer; extern;
begin
  status := ClKeypad4Scan(2, 14);
  if status <> 10 then goto 900;
  status := ClKeypad4Scan(2, 4);
  if status <> -1 then goto 900;
  status := ClDelayMs(100);
  if status <> 0 then goto 900;
  status := ClKeypad4Scan(2, 14);
  if (status <> 10) and (status <> 0) then goto 900;
  BusOk;
  goto 999;
900: BusError;
999:
end.
