{ SPDX-License-Identifier: MIT }
{ MCP4725 uses SCL pin 0, SDA pin 1, and 7-bit address 97 (hex 61). }
{ Code 2048 is half scale. Reading address 96 checks the missing-device error. }
program Peripheral;
label 900;
procedure clreport(status: integer); extern;
function ClDacWrite(a, b, c, d: integer): integer; extern;
function ClDacRead(a, b, c: integer): integer; extern;
begin
  if ClDacWrite(0, 1, 97, 2048) <> 0 then goto 900;
  if ClDacRead(0, 1, 97) <> 2048 then goto 900;
  if ClDacRead(0, 1, 96) <> -3 then goto 900;
  clreport(0);
900: clreport(1)
end.
