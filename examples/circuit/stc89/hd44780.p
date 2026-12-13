{ SPDX-License-Identifier: MIT }
program Peripheral(output);
label 900, 910;
function ClLcd16Begin(a, b, c, d: integer): integer; extern;
function ClLcd16Clear: integer; extern;
function ClLcd16Cursor(a, b: integer): integer; extern;
function ClLcd16Put(a: integer): integer; extern;
begin
  if ClLcd16Begin(6, 7, 38, 1) <> -3 then goto 900;
  if ClLcd16Begin(6, 7, 39, 1) <> 0 then goto 900;
  if ClLcd16Clear <> 0 then goto 900;
  if ClLcd16Cursor(0, 0) <> 0 then goto 900;
  if ClLcd16Put(72) <> 0 then goto 900;
  if ClLcd16Put(73) <> 0 then goto 900;
  if ClLcd16Cursor(2, 1) <> 0 then goto 900;
  if ClLcd16Put(79) <> 0 then goto 900;
  if ClLcd16Put(75) <> 0 then goto 900;
  writeln('BUS OK'); goto 910;
900: writeln('BUS ERROR');
910:
end.
