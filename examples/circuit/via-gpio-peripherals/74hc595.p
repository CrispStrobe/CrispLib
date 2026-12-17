{ SPDX-License-Identifier: MIT }
{ The clock shifts bits into the register. The latch copies the complete byte to QA through QH. }
{ Send a bit pattern to eight LEDs. }
program Peripheral(output);
label 900, 999;
var status: integer;
function ClShift595Write(a, b, c, d: integer): integer; extern;
function crisp_w65c22_circuit_init: integer; extern;
begin
  if crisp_w65c22_circuit_init <> 0 then goto 900;
  status := ClShift595Write(9, 8, 13, 165);
  if status <> 0 then goto 900;
  status := ClShift595Write(9, 8, 13, 256);
  if status <> -1 then goto 900;
  writeln('BUS OK');
  goto 999;
900: writeln('BUS ERROR');
999:
end.
