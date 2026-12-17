{ SPDX-License-Identifier: MIT }
{ MCP4725 uses SCL pin 5, SDA pin 4, and 7-bit address 97 (hex 61). }
{ Code 2048 is half scale. Reading address 96 checks the missing-device error. }
program Peripheral(output);
label 900;
function crisp_rp2040_i2c_circuit_init(scl, sda: integer): integer; extern;
procedure clreport(status: integer); extern;
function ClDacWrite(a, b, c, d: integer): integer; extern;
function ClDacRead(a, b, c: integer): integer; extern;
begin
  if crisp_rp2040_i2c_circuit_init(5, 4) <> 0 then goto 900;
  if ClDacWrite(5, 4, 97, 2048) <> 0 then goto 900;
  if ClDacRead(5, 4, 97) <> 2048 then goto 900;
  if ClDacRead(5, 4, 96) <> -3 then goto 900;
  clreport(0);
900: clreport(1)
end.
