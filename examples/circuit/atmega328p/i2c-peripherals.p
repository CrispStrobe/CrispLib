(* SPDX-License-Identifier: MIT *)
program wired_i2c;
label 900, 910, 999;
type LcdLine = packed array [1..5] of char;
var status: integer; message: LcdLine;
function ClPcf8574Write(scl, sda, address, octet: integer): integer; extern;
function ClPcf8574Read(scl, sda, address: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
function ClLcd16Begin(scl, sda, address, backlight: integer): integer; extern;
function ClLcd16Clear: integer; extern;
function ClLcd16Cursor(column, row: integer): integer; extern;
function ClRtcSetSecond(scl, sda, value: integer): integer; extern;
function ClRtcReadClock(scl, sda: integer): integer; extern;
function ClRtcSecond: integer; extern;
function ClRtcTemperatureCode(scl, sda: integer): integer; extern;
function ClDacWrite(scl, sda, address, code: integer): integer; extern;
function ClDacRead(scl, sda, address: integer): integer; extern;
function ClEepromWriteByte(scl, sda, address, index, octet: integer): integer; extern;
function ClEepromReadByte(scl, sda, address, index: integer): integer; extern;
function ClLcd16Text(var text: LcdLine; length: integer): integer; extern;
procedure I2cOk; extern;
procedure I2cHeld; extern;
procedure I2cError; extern;

begin
  status := ClPcf8574Write(19, 18, 32, 251);
  if status = -2 then
  begin
    if ClDelayMs(5) <> 0 then goto 910;
    status := ClPcf8574Write(19, 18, 32, 251)
  end;
  if status = -2 then goto 900;
  if status <> 0 then goto 910;
  if ClPcf8574Read(19, 18, 32) <> 251 then goto 910;
  if ClPcf8574Read(19, 18, 33) <> -3 then goto 910;
  if ClLcd16Begin(19, 18, 39, 1) <> 0 then goto 910;
  if ClLcd16Clear <> 0 then goto 910;
  if ClLcd16Cursor(0, 0) <> 0 then goto 910;
  message := 'CRISP';
  if ClLcd16Text(message, 5) <> 0 then goto 910;
  if ClLcd16Cursor(2, 1) <> 0 then goto 910;
  message := 'OK   ';
  if ClLcd16Text(message, 2) <> 0 then goto 910;
  if ClRtcSetSecond(19, 18, 12) <> 0 then goto 910;
  if ClRtcReadClock(19, 18) <> 0 then goto 910;
  if ClRtcSecond <> 12 then goto 910;
  if ClRtcTemperatureCode(19, 18) <> 471 then goto 910;
  if ClDacWrite(19, 18, 97, 3072) <> 0 then goto 910;
  if ClDacRead(19, 18, 97) <> 3072 then goto 910;
  if ClEepromWriteByte(19, 18, 80, 255, 195) <> 0 then goto 910;
  if ClEepromReadByte(19, 18, 80, 255) <> 195 then goto 910;
  if ClEepromWriteByte(19, 18, 81, 255, 166) <> 0 then goto 910;
  if ClEepromReadByte(19, 18, 81, 255) <> 255 then goto 910;
  I2cOk;
  goto 999;
900: I2cHeld;
  goto 999;
910: I2cError;
999:
end.
