{ SPDX-License-Identifier: MIT }
{ Combine the cached low and high bytes as low + 256 * high to get the light reading in lux. }
program Peripheral(output);
label 900;
var status: integer;
function ClLightBegin(a, b, c: integer): integer; extern;
function ClLightSample(a, b, c: integer): integer; extern;
function ClLightLowByte: integer; extern;
function ClLightHighByte: integer; extern;
begin
  status := ClLightBegin(6, 7, 92);
  if status <> 0 then goto 900;
  status := ClLightSample(6, 7, 92);
  if status <> 0 then goto 900;
  status := ClLightLowByte;
  if status <> 64 then goto 900;
  status := ClLightHighByte;
  if status <> 156 then goto 900;
  status := ClLightSample(6, 7, 0);
  if status <> -1 then goto 900;
  status := ClLightLowByte;
  if status <> -1 then goto 900;
  writeln('BUS OK'); halt;
900: writeln('BUS ERROR');
end.
