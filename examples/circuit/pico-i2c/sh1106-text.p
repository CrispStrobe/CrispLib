(* SPDX-License-Identifier: MIT *)
program sh1106_text;
type OledLine = packed array [1..16] of char;
var message: OledLine;
function crisp_oled_begin_sh1106(bus, address, column: integer): integer; extern;
function crisp_oled_fill(ink: integer): integer; extern;
function crisp_oled_text(x, y: integer; var text: OledLine; length, ink: integer): integer; extern;
function crisp_oled_show: integer; extern;

function crisp_rp2040_i2c_circuit_init(scl, sda: integer): integer; extern;

procedure clreport(status: integer); extern;

procedure check(status: integer);
begin
  if status <> 0 then clreport(1)
end;

begin
  check(crisp_rp2040_i2c_circuit_init(5, 4));
  check(crisp_oled_begin_sh1106(644, 60, 2));
  check(crisp_oled_fill(0));
  message := 'SH1106          ';
  check(crisp_oled_text(0, 5, message, 6, 1));
  message := 'OLED-READY      ';
  check(crisp_oled_text(20, 23, message, 10, 1));
  message := 'X               ';
  check(crisp_oled_text(126, 61, message, 1, 1));
  check(crisp_oled_show);
  clreport(0)
end.
