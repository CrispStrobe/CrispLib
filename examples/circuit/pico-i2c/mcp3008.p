{ SPDX-License-Identifier: MIT }
{ The SPI ADC returns codes 0 to 1023. A single-ended input at half the reference reads about 512. }
program Peripheral;
label 900;
var status: integer;
procedure clreport(status: integer); extern;
function ClAdcSelect(a, b, c, d: integer): integer; extern;
function ClAdcReadSingle(a: integer): integer; extern;
function ClAdcReadDifferential(a: integer): integer; extern;
function crisp_rp2040_circuit_init: integer; extern;
begin
  status := crisp_rp2040_circuit_init;
  if status <> 0 then goto 900;
  status := ClAdcSelect(18, 19, 20, 16);
  if status <> 0 then goto 900;
  status := ClAdcReadSingle(0);
  if status <> 512 then goto 900;
  status := ClAdcReadSingle(3);
  if status <> 767 then goto 900;
  status := ClAdcReadDifferential(0);
  if status <> 512 then goto 900;
  status := ClAdcReadSingle(8);
  if status <> -1 then goto 900;
  clreport(0);
900: clreport(1)
end.
