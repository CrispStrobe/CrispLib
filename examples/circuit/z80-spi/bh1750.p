{ SPDX-License-Identifier: MIT }
{ Combine the cached low and high bytes as low + 256 * high to get the light reading in lux. }
program Peripheral;
label 900, 999;
var status: integer;
procedure BusOk; extern;
procedure BusError; extern;
function ClLightBegin(a, b, c: integer): integer; extern;
function ClLightSample(a, b, c: integer): integer; extern;
function ClLightLowByte: integer; extern;
function ClLightHighByte: integer; extern;
begin
  status := ClLightBegin(14, 15, 92);
  if status <> 0 then goto 900;
  status := ClLightSample(14, 15, 92);
  if status <> 0 then goto 900;
  status := ClLightLowByte;
  if status <> 64 then goto 900;
  status := ClLightHighByte;
  if status <> 156 then goto 900;
  status := ClLightSample(14, 15, 0);
  if status <> -1 then goto 900;
  status := ClLightLowByte;
  if status <> -1 then goto 900;
  BusOk;
  goto 999;
900: BusError;
999:
end.
