{ SPDX-License-Identifier: MIT }
{ Combine the cached low and high bytes as low + 256 * high to get the light reading in lux. }
program Peripheral;
label 900;
var status: integer;
procedure clreport(status: integer); extern;
function ClLightBegin(a, b, c: integer): integer; extern;
function ClLightSample(a, b, c: integer): integer; extern;
function ClLightLowByte: integer; extern;
function ClLightHighByte: integer; extern;
function crisp_rp2040_i2c_circuit_init(scl, sda: integer): integer; extern;
begin
  status := crisp_rp2040_i2c_circuit_init(5, 4);
  if status <> 0 then goto 900;
  status := ClLightBegin(5, 4, 92);
  if status <> 0 then goto 900;
  status := ClLightSample(5, 4, 92);
  if status <> 0 then goto 900;
  status := ClLightLowByte;
  if status <> 64 then goto 900;
  status := ClLightHighByte;
  if status <> 156 then goto 900;
  status := ClLightSample(5, 4, 0);
  if status <> -1 then goto 900;
  status := ClLightLowByte;
  if status <> -1 then goto 900;
  clreport(0);
900: clreport(1)
end.
