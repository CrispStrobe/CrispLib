{ SPDX-License-Identifier: MIT }
program Peripheral;
label 900, 999;
procedure I2cOk; extern;
procedure I2cError; extern;
function ClDacWrite(a, b, c, d: integer): integer; extern;
function ClDacRead(a, b, c: integer): integer; extern;
begin
  if ClDacWrite(0, 1, 97, 2048) <> 0 then goto 900;
  if ClDacRead(0, 1, 97) <> 2048 then goto 900;
  if ClDacRead(0, 1, 96) <> -3 then goto 900;
  I2cOk;
  goto 999;
900: I2cError;
999:
end.
