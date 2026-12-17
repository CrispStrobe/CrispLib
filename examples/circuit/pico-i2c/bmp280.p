{ SPDX-License-Identifier: MIT }
{ Temperature 2750 is 27.50 C. Pressure 9876 is 98760 Pa. }
program Peripheral(output);
label 900;
var status: integer;
function crisp_rp2040_i2c_circuit_init(scl, sda: integer): integer; extern;
procedure clreport(status: integer); extern;
function ClBmp280Begin(a, b, c: integer): integer; extern;
function ClBmp280Sample(a, b, c: integer): integer; extern;
function ClBmp280TemperatureCode: integer; extern;
function ClBmp280Pressure: integer; extern;
begin
  status := crisp_rp2040_i2c_circuit_init(5, 4);
  if status <> 0 then goto 900;
  status := ClBmp280Begin(5, 4, 119);
  if status <> 0 then goto 900;
  status := ClBmp280Sample(5, 4, 119);
  if status <> 0 then goto 900;
  status := ClBmp280TemperatureCode;
  if status <> 2750 then goto 900;
  status := ClBmp280Pressure;
  if status <> 9876 then goto 900;
  status := ClBmp280Sample(5, 4, 118);
  if status <> -3 then goto 900;
  status := ClBmp280TemperatureCode;
  if status <> -1 then goto 900;
  status := ClBmp280Pressure;
  if status <> -1 then goto 900;
  clreport(0); halt;
900: if status < 0 then clreport(status) else clreport(1);
end.
