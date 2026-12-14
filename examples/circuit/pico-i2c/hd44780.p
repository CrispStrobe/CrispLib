{ SPDX-License-Identifier: MIT }
program Peripheral(output);
label 900;
type LcdText = packed array [1..2] of char;
var message: LcdText;
function crisp_rp2040_i2c_circuit_init(scl, sda: integer): integer; extern;
procedure clreport(status: integer); extern;
function ClLcd16Begin(a, b, c, d: integer): integer; extern;
function ClLcd16Clear: integer; extern;
function ClLcd16Cursor(a, b: integer): integer; extern;
function ClLcd16Text(var text: LcdText; length: integer): integer; extern;
begin
  if crisp_rp2040_i2c_circuit_init(5, 4) <> 0 then goto 900;
  if ClLcd16Begin(5, 4, 38, 1) <> -3 then goto 900;
  if ClLcd16Begin(5, 4, 39, 1) <> 0 then goto 900;
  if ClLcd16Clear <> 0 then goto 900;
  if ClLcd16Cursor(0, 0) <> 0 then goto 900;
  message := 'HI';
  if ClLcd16Text(message, 2) <> 0 then goto 900;
  if ClLcd16Cursor(2, 1) <> 0 then goto 900;
  message := 'OK';
  if ClLcd16Text(message, 2) <> 0 then goto 900;
  clreport(0);
900: clreport(1)
end.
