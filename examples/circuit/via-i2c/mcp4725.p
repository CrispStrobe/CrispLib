{ SPDX-License-Identifier: MIT }
{ MCP4725 uses SCL pin 14, SDA pin 15, and 7-bit address 97 (hex 61). }
{ Code 2048 is half scale. Reading address 96 checks the missing-device error. }
program Peripheral;
label 900, 999;
procedure via_report(code: integer); extern;
function crisp_w65c22_i2c_circuit_init: integer; extern;
function ClDacWrite(a, b, c, d: integer): integer; extern;
function ClDacRead(a, b, c: integer): integer; extern;
begin
  if crisp_w65c22_i2c_circuit_init <> 0 then goto 900;
  if ClDacWrite(14, 15, 97, 2048) <> 0 then goto 900;
  if ClDacRead(14, 15, 97) <> 2048 then goto 900;
  if ClDacRead(14, 15, 96) <> -3 then goto 900;
  via_report(0);
  goto 999;
900: via_report(3);
999:
end.
