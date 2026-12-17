{ SPDX-License-Identifier: MIT }
{ EEPROM offsets are 0 to 255. Write one byte, wait for programming, then read the same offset. }
program Peripheral;
label 900, 999;
procedure I2cOk; extern;
procedure I2cError; extern;
function ClEepromWriteByte(a, b, c, d, e: integer): integer; extern;
function ClEepromReadByte(a, b, c, d: integer): integer; extern;
begin
  if ClEepromWriteByte(14, 15, 80, 7, 91) <> 0 then goto 900;
  if ClEepromReadByte(14, 15, 80, 7) <> 91 then goto 900;
  if ClEepromReadByte(14, 15, 81, 7) <> -3 then goto 900;
  I2cOk;
  goto 999;
900: I2cError;
999:
end.
