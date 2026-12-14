(* SPDX-License-Identifier: MIT *)
program oled_text;
label 900, 910;
type OledLine = packed array [1..16] of char;
var message: OledLine;
function crisp_oled_begin(bus, address: integer): integer; extern;
function crisp_oled_fill(ink: integer): integer; extern;
function crisp_oled_text(x, y: integer; var text: OledLine; length, ink: integer): integer; extern;
begin
  if crisp_oled_begin(775, 60) <> 0 then goto 900;
  if crisp_oled_fill(0) <> 0 then goto 900;
  message := 'CRISPLIB        ';
  if crisp_oled_text(4, 8, message, 8, 1) <> 0 then goto 900;
  message := 'OLED-READY      ';
  if crisp_oled_text(20, 24, message, 10, 1) <> 0 then goto 900;
  message := 'X               ';
  if crisp_oled_text(126, 56, message, 1, 1) <> 0 then goto 900;
  writeln('OLED OK'); goto 910;
900: writeln('OLED ERROR');
910:
end.
