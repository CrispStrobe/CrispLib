{ SPDX-License-Identifier: MIT }
{ The clock shifts bits into the register. The latch copies the complete byte to QA through QH. }
{ Send a bit pattern to eight LEDs. }
program Peripheral(output);
label 900, 999;
var status: integer;
function ClShift595Write(a, b, c, d: integer): integer; extern;
begin
  status := ClShift595Write(0, 2, 1, 165);
  if status <> 0 then goto 900;
  status := ClShift595Write(0, 2, 1, 256);
  if status <> -1 then goto 900;
  writeln('BUS OK');
  goto 999;
900: writeln('BUS ERROR');
999:
end.
