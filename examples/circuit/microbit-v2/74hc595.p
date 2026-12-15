{ SPDX-License-Identifier: MIT }
{ Send a bit pattern to eight LEDs. }
program Peripheral(output);
label 900, 999;
var status: integer;
procedure ClReport(status: integer); extern;
function ClShift595Write(a, b, c, d: integer): integer; extern;
begin
  status := ClShift595Write(0, 13, 1, 165);
  if status <> 0 then goto 900;
  status := ClShift595Write(0, 13, 1, 256);
  if status <> -1 then goto 900;
  ClReport(0);
  goto 999;
900: ClReport(1);
999:
end.
