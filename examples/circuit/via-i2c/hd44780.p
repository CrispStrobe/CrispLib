{ SPDX-License-Identifier: MIT }
program Peripheral;
label 900, 999;
type LcdText = packed array [1..2] of char;
var message: LcdText;
procedure via_report(code: integer); extern;
function crisp_w65c22_i2c_circuit_init: integer; extern;
function ClLcd16Begin(a, b, c, d: integer): integer; extern;
function ClLcd16Clear: integer; extern;
function ClLcd16Cursor(a, b: integer): integer; extern;
function ClLcd16Text(var text: LcdText; length: integer): integer; extern;
begin
  if crisp_w65c22_i2c_circuit_init <> 0 then goto 900;
  if ClLcd16Begin(14, 15, 38, 1) <> -3 then goto 900;
  if ClLcd16Begin(14, 15, 39, 1) <> 0 then goto 900;
  if ClLcd16Clear <> 0 then goto 900;
  if ClLcd16Cursor(0, 0) <> 0 then goto 900;
  message := 'HI';
  if ClLcd16Text(message, 2) <> 0 then goto 900;
  if ClLcd16Cursor(2, 1) <> 0 then goto 900;
  message := 'OK';
  if ClLcd16Text(message, 2) <> 0 then goto 900;
  via_report(0);
  goto 999;
900: via_report(3);
999:
end.
