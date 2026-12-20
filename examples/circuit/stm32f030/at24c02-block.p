{ SPDX-License-Identifier: MIT }
program Storage;
label 900;
procedure clreport(status: integer); extern;
function ClEepromSelect(scl, sda, address: integer): integer; extern;
function ClEepromPut(slot, octet: integer): integer; extern;
function ClEepromGet(slot: integer): integer; extern;
function ClEepromSave(start, count: integer): integer; extern;
function ClEepromLoad(start, count: integer): integer; extern;
function ClEepromBytesCompleted: integer; extern;
begin
  { PA0 is SCL, PA1 is SDA. Save ten bytes from offset 7 across three EEPROM pages. }
  if ClEepromSelect(1, 0, 80) <> -1 then goto 900;
  if ClEepromSelect(0, 1, 80) <> 0 then goto 900;
  if ClEepromPut(0, 91) <> 0 then goto 900;
  if ClEepromPut(1, 166) <> 0 then goto 900;
  if ClEepromPut(2, 0) <> 0 then goto 900;
  if ClEepromPut(3, 1) <> 0 then goto 900;
  if ClEepromPut(4, 2) <> 0 then goto 900;
  if ClEepromPut(5, 3) <> 0 then goto 900;
  if ClEepromPut(6, 4) <> 0 then goto 900;
  if ClEepromPut(7, 5) <> 0 then goto 900;
  if ClEepromPut(8, 6) <> 0 then goto 900;
  if ClEepromPut(9, 195) <> 0 then goto 900;
  if ClEepromSave(7, 10) <> 0 then goto 900;
  if ClEepromBytesCompleted <> 10 then goto 900;
  if ClEepromPut(1, 0) <> 0 then goto 900;
  if ClEepromLoad(7, 10) <> 0 then goto 900;
  if ClEepromBytesCompleted <> 10 then goto 900;
  if ClEepromGet(0) <> 91 then goto 900;
  if ClEepromGet(1) <> 166 then goto 900;
  if ClEepromGet(2) <> 0 then goto 900;
  if ClEepromGet(3) <> 1 then goto 900;
  if ClEepromGet(4) <> 2 then goto 900;
  if ClEepromGet(5) <> 3 then goto 900;
  if ClEepromGet(6) <> 4 then goto 900;
  if ClEepromGet(7) <> 5 then goto 900;
  if ClEepromGet(8) <> 6 then goto 900;
  if ClEepromGet(9) <> 195 then goto 900;
  if ClEepromSelect(0, 1, 82) <> 0 then goto 900;
  if ClEepromLoad(7, 1) <> -3 then goto 900;
  if ClEepromBytesCompleted <> 0 then goto 900;
  if ClEepromGet(1) <> 166 then goto 900;
  clreport(0);
900: clreport(1)
end.
