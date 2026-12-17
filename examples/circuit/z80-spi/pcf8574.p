{ SPDX-License-Identifier: MIT }
{ A 1 releases the pin for input. A 0 drives the pin low. Read back the levels at the pins. }
program Peripheral;
label 900, 999;
procedure I2cOk; extern;
procedure I2cError; extern;
function ClPcf8574Write(a, b, c, d: integer): integer; extern;
function ClPcf8574Read(a, b, c: integer): integer; extern;
begin
  if ClPcf8574Write(14, 15, 32, 251) <> 0 then goto 900;
  if ClPcf8574Read(14, 15, 32) <> 250 then goto 900;
  if ClPcf8574Read(14, 15, 33) <> -3 then goto 900;
  I2cOk;
  goto 999;
900: I2cError;
999:
end.
