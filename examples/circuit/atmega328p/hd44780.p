{ SPDX-License-Identifier: MIT }
program Peripheral;
label 900, 999;
type LcdText = packed array [1..2] of char;
var message: LcdText;
procedure I2cOk; extern;
procedure I2cError; extern;
function ClLcd16Begin(a, b, c, d: integer): integer; extern;
function ClLcd16Clear: integer; extern;
function ClLcd16Cursor(a, b: integer): integer; extern;
function ClLcd16Text(var text: LcdText; length: integer): integer; extern;
begin
  if ClLcd16Begin(19, 18, 38, 1) <> -3 then goto 900;
  if ClLcd16Begin(19, 18, 39, 1) <> 0 then goto 900;
  if ClLcd16Clear <> 0 then goto 900;
  if ClLcd16Cursor(0, 0) <> 0 then goto 900;
  message := 'HI';
  if ClLcd16Text(message, 2) <> 0 then goto 900;
  if ClLcd16Cursor(2, 1) <> 0 then goto 900;
  message := 'OK';
  if ClLcd16Text(message, 2) <> 0 then goto 900;
  I2cOk;
  goto 999;
900: I2cError;
999:
end.
