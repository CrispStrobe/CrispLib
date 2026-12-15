{ SPDX-License-Identifier: MIT }
{ Send a bit pattern to eight LEDs. }
program Peripheral(output);
label 900, 999;
var status: integer;
procedure BusOk; extern;
procedure BusError; extern;
function ClShift595Write(a, b, c, d: integer): integer; extern;
begin
  status := ClShift595Write(6, 7, 8, 165);
  if status <> 0 then goto 900;
  status := ClShift595Write(6, 7, 8, 256);
  if status <> -1 then goto 900;
  BusOk;
  goto 999;
900: BusError;
999:
end.
