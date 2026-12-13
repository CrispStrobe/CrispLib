{ SPDX-License-Identifier: MIT }
program Peripheral(output);
label 900, 910;
function ClEepromWriteByte(a, b, c, d, e: integer): integer; extern;
function ClEepromReadByte(a, b, c, d: integer): integer; extern;
begin
  if ClEepromWriteByte(6, 7, 80, 7, 91) <> 0 then goto 900;
  if ClEepromReadByte(6, 7, 80, 7) <> 91 then goto 900;
  if ClEepromReadByte(6, 7, 81, 7) <> -3 then goto 900;
  writeln('BUS OK'); goto 910;
900: writeln('BUS ERROR');
910:
end.
