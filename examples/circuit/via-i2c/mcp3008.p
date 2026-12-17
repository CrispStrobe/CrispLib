{ SPDX-License-Identifier: MIT }
{ The SPI ADC returns codes 0 to 1023. A single-ended input at half the reference reads about 512. }
program Peripheral;
label 900, 999;
var status: integer;
procedure via_bus_report(status: integer); extern;
function crisp_w65c22_i2c_circuit_init: integer; extern;
function ClAdcSelect(a, b, c, d: integer): integer; extern;
function ClAdcReadSingle(a: integer): integer; extern;
function ClAdcReadDifferential(a: integer): integer; extern;
begin
  if crisp_w65c22_i2c_circuit_init <> 0 then goto 900;
  status := ClAdcSelect(8, 9, 11, 12);
  if status <> 0 then goto 900;
  status := ClAdcReadSingle(0);
  if status <> 512 then goto 900;
  status := ClAdcReadSingle(3);
  if status <> 767 then goto 900;
  status := ClAdcReadDifferential(0);
  if status <> 512 then goto 900;
  status := ClAdcReadSingle(8);
  if status <> -1 then goto 900;
  via_bus_report(0);
  goto 999;
900: via_bus_report(1);
999:
end.
