(* SPDX-License-Identifier: MIT *)
program sh1106_text;
label 900, 910;
type OledLine = packed array [1..16] of char;
var message: OledLine;
function crisp_oled_begin_sh1106(bus, address, column: integer): integer; extern;
function crisp_oled_fill(ink: integer): integer; extern;
function crisp_oled_text(x, y: integer; var text: OledLine; length, ink: integer): integer; extern;
begin
  if crisp_oled_begin_sh1106(775, 60, 2) <> 0 then goto 900;
  if crisp_oled_fill(0) <> 0 then goto 900;
  message := 'SH1106          ';
  if crisp_oled_text(0, 8, message, 6, 1) <> 0 then goto 900;
  message := 'OLED-READY      ';
  if crisp_oled_text(20, 24, message, 10, 1) <> 0 then goto 900;
  message := 'X               ';
  if crisp_oled_text(126, 56, message, 1, 1) <> 0 then goto 900;
  writeln('OLED OK'); goto 910;
900: writeln('OLED ERROR');
910:
end.
