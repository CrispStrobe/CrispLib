{ SPDX-License-Identifier: MIT }
{ Read TMP36 millivolts through an MCP3008. }
program Peripheral(output);
label 900, 999;
var status: integer;
function ClAdcSelect(a, b, c, d: integer): integer; extern;
function ClTmp36Millivolts(a, b: integer): integer; extern;
function ClDelayMs(a: integer): integer; extern;
function crisp_w65c22_circuit_init: integer; extern;
begin
  if crisp_w65c22_circuit_init <> 0 then goto 900;
  status := ClAdcSelect(8, 9, 11, 12);
  if status <> 0 then goto 900;
  status := ClTmp36Millivolts(0, 0);
  if status <> -1 then goto 900;
  status := ClTmp36Millivolts(0, 5000);
  if (status <> 747) then goto 900;
  status := ClDelayMs(100);
  if status <> 0 then goto 900;
  status := ClTmp36Millivolts(0, 5000);
  if (status <> 400) and (status <> 747) then goto 900;
  if status = 400 then writeln('LIVE OK');
  writeln('BUS OK');
  goto 999;
900: writeln('BUS ERROR');
999:
end.
