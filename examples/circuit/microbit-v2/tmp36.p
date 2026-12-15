{ SPDX-License-Identifier: MIT }
{ Read TMP36 millivolts through an MCP3008. }
program Peripheral(output);
label 900, 999;
var status: integer;
procedure ClReport(status: integer); extern;
function ClAdcSelect(a, b, c, d: integer): integer; extern;
function ClTmp36Millivolts(a, b: integer): integer; extern;
function ClDelayMs(a: integer): integer; extern;
begin
  status := ClAdcSelect(13, 15, 16, 14);
  if status <> 0 then goto 900;
  status := ClTmp36Millivolts(0, 0);
  if status <> -1 then goto 900;
  status := ClTmp36Millivolts(0, 3300);
  if ((status < 748) or (status > 751)) then goto 900;
  status := ClDelayMs(100);
  if status <> 0 then goto 900;
  status := ClTmp36Millivolts(0, 3300);
  if (status <> 400) and ((status < 748) or (status > 751)) then goto 900;
  ClReport(0);
  goto 999;
900: ClReport(1);
999:
end.
