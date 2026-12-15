{ SPDX-License-Identifier: MIT }
{ Read TMP36 millivolts through an MCP3008. }
program Peripheral(output);
label 900, 999;
var status: integer;
function crisp_rp2040_circuit_init: integer; extern;
function ClAdcSelect(a, b, c, d: integer): integer; extern;
function ClTmp36Millivolts(a, b: integer): integer; extern;
function ClDelayMs(a: integer): integer; extern;
begin
  if crisp_rp2040_circuit_init <> 0 then goto 900;
  status := ClAdcSelect(13, 11, 9, 12);
  if status <> 0 then goto 900;
  status := ClTmp36Millivolts(0, 0);
  if status <> -1 then goto 900;
  status := ClTmp36Millivolts(0, 3300);
  if ((status < 748) or (status > 751)) then goto 900;
  status := ClDelayMs(100);
  if status <> 0 then goto 900;
  status := ClTmp36Millivolts(0, 3300);
  if (status <> 400) and ((status < 748) or (status > 751)) then goto 900;
  writeln('BUS OK');
  goto 999;
900: writeln('BUS ERROR');
999:
end.
