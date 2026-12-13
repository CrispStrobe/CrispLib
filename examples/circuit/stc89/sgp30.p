{ SPDX-License-Identifier: MIT }
program Sensor(output);
label 900, 920;
var status: integer;
function ClSgp30Sample(a, b, c: integer): integer; extern;
function ClSgp30HydrogenByte(a: integer): integer; extern;
function ClSgp30EthanolByte(a: integer): integer; extern;
begin
  status := ClSgp30Sample(6, 7, 88);
  if status <> 0 then goto 900;
  status := ClSgp30HydrogenByte(0);
  if status <> 0 then goto 920;
  status := ClSgp30HydrogenByte(1);
  if status <> 38 then goto 920;
  status := ClSgp30EthanolByte(1);
  if status <> 26 then goto 920;
  status := ClSgp30Sample(6, 7, 0);
  if status <> -1 then goto 920;
  status := ClSgp30HydrogenByte(0);
  if status <> -1 then goto 920;
  writeln('SENSOR OK'); halt;
900: if status = -9 then begin writeln('SENSOR CRC'); halt end;
920: writeln('SENSOR ERROR');
end.
