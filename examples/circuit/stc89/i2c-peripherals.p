(* SPDX-License-Identifier: MIT *)
program wired_i2c;
label 900, 910, 999;
var status: integer;
function ClPcf8574Write(scl, sda, address, octet: integer): integer; extern;
function ClPcf8574Read(scl, sda, address: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
function ClLcd16Begin(scl, sda, address, backlight: integer): integer; extern;
function ClLcd16Put(octet: integer): integer; extern;
function ClLcd16Cursor(column, row: integer): integer; extern;
function ClRtcSetSecond(scl, sda, value: integer): integer; extern;
function ClRtcReadClock(scl, sda: integer): integer; extern;
function ClRtcSecond: integer; extern;
function ClDacWrite(scl, sda, address, code: integer): integer; extern;
function ClDacRead(scl, sda, address: integer): integer; extern;
function ClEepromWriteByte(scl, sda, address, index, octet: integer): integer; extern;
function ClEepromReadByte(scl, sda, address, index: integer): integer; extern;

procedure clreport(status: integer); extern;
begin
  status := ClPcf8574Write(6, 7, 32, 251);
  if status = -2 then
  begin
    if ClDelayMs(5) <> 0 then goto 910;
    status := ClPcf8574Write(6, 7, 32, 251)
  end;
  if status = -2 then goto 900;
  if status <> 0 then goto 910;
  if ClPcf8574Read(6, 7, 32) <> 251 then goto 910;
  if ClLcd16Begin(6, 7, 39, 1) <> 0 then goto 910;
  if ClLcd16Put(72) <> 0 then goto 910;
  if ClLcd16Put(73) <> 0 then goto 910;
  if ClLcd16Cursor(2, 1) <> 0 then goto 910;
  if ClLcd16Put(79) <> 0 then goto 910;
  if ClLcd16Put(75) <> 0 then goto 910;
  if ClRtcSetSecond(6, 7, 12) <> 0 then goto 910;
  if ClRtcReadClock(6, 7) <> 0 then goto 910;
  if ClRtcSecond <> 12 then goto 910;
  if ClDacWrite(6, 7, 97, 3072) <> 0 then goto 910;
  if ClDacRead(6, 7, 97) <> 3072 then goto 910;
  if ClEepromWriteByte(6, 7, 80, 255, 195) <> 0 then goto 910;
  if ClEepromReadByte(6, 7, 80, 255) <> 195 then goto 910;
  if ClEepromWriteByte(6, 7, 81, 255, 166) <> 0 then goto 910;
  if ClEepromReadByte(6, 7, 81, 255) <> 255 then goto 910;
  clreport(0);
  goto 999;
900: clreport(2);
  goto 999;
910: clreport(1);
999:
end.
