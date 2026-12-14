{ SPDX-License-Identifier: MIT }
program Peripheral;
label 900, 999;
procedure I2cOk; extern;
procedure I2cError; extern;
function ClPcf8574Write(a, b, c, d: integer): integer; extern;
function ClPcf8574Read(a, b, c: integer): integer; extern;
begin
  if ClPcf8574Write(19, 18, 32, 251) <> 0 then goto 900;
  if ClPcf8574Read(19, 18, 32) <> 250 then goto 900;
  if ClPcf8574Read(19, 18, 33) <> -3 then goto 900;
  I2cOk;
  goto 999;
900: I2cError;
999:
end.
