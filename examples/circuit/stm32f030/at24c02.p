{ SPDX-License-Identifier: MIT }
program Peripheral;
label 900;
procedure clreport(status: integer); extern;
function ClEepromWriteByte(a, b, c, d, e: integer): integer; extern;
function ClEepromReadByte(a, b, c, d: integer): integer; extern;
begin
  if ClEepromWriteByte(0, 1, 80, 7, 91) <> 0 then goto 900;
  if ClEepromReadByte(0, 1, 80, 7) <> 91 then goto 900;
  if ClEepromReadByte(0, 1, 81, 7) <> -3 then goto 900;
  clreport(0);
900: clreport(1)
end.
