(* SPDX-License-Identifier: MIT *)
program lcd20;
label 900, 910;
type LcdLine = packed array [1..20] of char;
var message: LcdLine;
function crisp_lcd_begin(bus, address, geometry, backlight: integer): integer; extern;
function crisp_lcd_clear: integer; extern;
function crisp_lcd_set_cursor(column, row: integer): integer; extern;
function crisp_lcd_write(var text: LcdLine; length: integer): integer; extern;
begin
  if crisp_lcd_begin(775, 39, 1, 1) <> 0 then goto 900;
  if crisp_lcd_clear <> 0 then goto 900;
  if crisp_lcd_set_cursor(0, 0) <> 0 then goto 900;
  message := 'CRISPLIB            ';
  if crisp_lcd_write(message, 8) <> 0 then goto 900;
  if crisp_lcd_set_cursor(2, 1) <> 0 then goto 900;
  message := 'READY               ';
  if crisp_lcd_write(message, 5) <> 0 then goto 900;
  if crisp_lcd_set_cursor(0, 2) <> 0 then goto 900;
  message := 'ROW-THREE           ';
  if crisp_lcd_write(message, 9) <> 0 then goto 900;
  if crisp_lcd_set_cursor(15, 3) <> 0 then goto 900;
  message := 'EDGE!               ';
  if crisp_lcd_write(message, 5) <> 0 then goto 900;
  writeln('LCD OK'); goto 910;
900: writeln('LCD ERROR');
910:
end.
