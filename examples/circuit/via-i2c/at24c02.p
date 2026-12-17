{ SPDX-License-Identifier: MIT }
{ EEPROM offsets are 0 to 255. Write one byte, wait for programming, then read the same offset. }
program Peripheral;
label 900, 999;
procedure via_report(code: integer); extern;
function crisp_w65c22_i2c_circuit_init: integer; extern;
function ClEepromWriteByte(a, b, c, d, e: integer): integer; extern;
function ClEepromReadByte(a, b, c, d: integer): integer; extern;
begin
  if crisp_w65c22_i2c_circuit_init <> 0 then goto 900;
  if ClEepromWriteByte(14, 15, 80, 7, 91) <> 0 then goto 900;
  if ClEepromReadByte(14, 15, 80, 7) <> 91 then goto 900;
  if ClEepromReadByte(14, 15, 81, 7) <> -3 then goto 900;
  via_report(0);
  goto 999;
900: via_report(3);
999:
end.
