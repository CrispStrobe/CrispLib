{ SPDX-License-Identifier: MIT }
{ EEPROM offsets are 0 to 255. Write one byte, wait for programming, then read the same offset. }
program Peripheral(output);
label 900;
function crisp_rp2040_i2c_circuit_init(scl, sda: integer): integer; extern;
procedure clreport(status: integer); extern;
function ClEepromWriteByte(a, b, c, d, e: integer): integer; extern;
function ClEepromReadByte(a, b, c, d: integer): integer; extern;
begin
  if crisp_rp2040_i2c_circuit_init(5, 4) <> 0 then goto 900;
  if ClEepromWriteByte(5, 4, 80, 7, 91) <> 0 then goto 900;
  if ClEepromReadByte(5, 4, 80, 7) <> 91 then goto 900;
  if ClEepromReadByte(5, 4, 81, 7) <> -3 then goto 900;
  clreport(0);
900: clreport(1)
end.
