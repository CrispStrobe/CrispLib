(* SPDX-License-Identifier: MIT *)
program lcd20(output);
type LcdLine = packed array [1..20] of char;
var message: LcdLine;
function crisp_lcd_begin(bus, address, geometry, backlight: integer): integer; extern;
function crisp_lcd_clear: integer; extern;
function crisp_lcd_set_cursor(column, row: integer): integer; extern;
function crisp_lcd_write(var text: LcdLine; length: integer): integer; extern;
function crisp_rp2040_i2c_circuit_init(scl, sda: integer): integer; extern;

procedure check(status: integer);
begin
  if status <> 0 then
    begin
      writeln('LCD ERROR');
      halt
    end
end;

begin
  check(crisp_rp2040_i2c_circuit_init(5, 4));
  check(crisp_lcd_begin(644, 39, 1, 1));
  check(crisp_lcd_clear);
  check(crisp_lcd_set_cursor(0, 0));
  message := 'CRISPLIB            ';
  check(crisp_lcd_write(message, 8));
  check(crisp_lcd_set_cursor(2, 1));
  message := 'READY               ';
  check(crisp_lcd_write(message, 5));
  check(crisp_lcd_set_cursor(0, 2));
  message := 'ROW-THREE           ';
  check(crisp_lcd_write(message, 9));
  check(crisp_lcd_set_cursor(15, 3));
  message := 'EDGE!               ';
  check(crisp_lcd_write(message, 5));
  writeln('LCD OK')
end.
