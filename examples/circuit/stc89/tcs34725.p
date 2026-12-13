{ SPDX-License-Identifier: MIT }
program Sensor(output);
label 900, 920;
var status: integer;
function ClTcs34725Begin(a, b, c: integer): integer; extern;
function ClTcs34725Sample(a, b, c: integer): integer; extern;
function ClTcs34725ClearByte(a: integer): integer; extern;
function ClTcs34725BlueByte(a: integer): integer; extern;
begin
  status := ClTcs34725Begin(6, 7, 41);
  if status <> 0 then goto 900;
  status := ClTcs34725Sample(6, 7, 41);
  if status <> 0 then goto 900;
  status := ClTcs34725ClearByte(0);
  if status <> 80 then goto 920;
  status := ClTcs34725ClearByte(1);
  if status <> 195 then goto 920;
  status := ClTcs34725BlueByte(1);
  if status <> 255 then goto 920;
  status := ClTcs34725Sample(6, 7, 0);
  if status <> -1 then goto 920;
  status := ClTcs34725ClearByte(0);
  if status <> -1 then goto 920;
  writeln('SENSOR OK'); halt;
900: if status = -7 then begin writeln('SENSOR ID'); halt end;
  if status = -8 then begin writeln('SENSOR READY'); halt end;
920: writeln('SENSOR ERROR');
end.
