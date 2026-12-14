(* SPDX-License-Identifier: MIT *)
program lcd16;
label 900;
type LcdText = packed array [1..2] of char;
var message: LcdText;
function crisp_lcd_begin(bus, address, geometry, backlight: integer): integer; extern;
function crisp_lcd_clear: integer; extern;
function crisp_lcd_set_cursor(column, row: integer): integer; extern;
function crisp_lcd_write(var text: LcdText; length: integer): integer; extern;
procedure clreport(status: integer); extern;

begin
  if crisp_lcd_begin(1, 38, 0, 1) <> -3 then goto 900;
  if crisp_lcd_begin(1, 39, 0, 1) <> 0 then goto 900;
  if crisp_lcd_clear <> 0 then goto 900;
  if crisp_lcd_set_cursor(0, 0) <> 0 then goto 900;
  message := 'HI';
  if crisp_lcd_write(message, 2) <> 0 then goto 900;
  if crisp_lcd_set_cursor(2, 1) <> 0 then goto 900;
  message := 'OK';
  if crisp_lcd_write(message, 2) <> 0 then goto 900;
  clreport(0);
900: clreport(1)
end.
