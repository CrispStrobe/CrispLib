{ SPDX-License-Identifier: MIT }
{ MCP4725 uses SCL pin 6, SDA pin 7, and 7-bit address 97 (hex 61). }
{ Code 2048 is half scale. Reading address 96 checks the missing-device error. }
program Peripheral(output);
label 900, 910;
function ClDacWrite(a, b, c, d: integer): integer; extern;
function ClDacRead(a, b, c: integer): integer; extern;
begin
  if ClDacWrite(6, 7, 97, 2048) <> 0 then goto 900;
  if ClDacRead(6, 7, 97) <> 2048 then goto 900;
  if ClDacRead(6, 7, 96) <> -3 then goto 900;
  writeln('BUS OK'); goto 910;
900: writeln('BUS ERROR');
910:
end.
