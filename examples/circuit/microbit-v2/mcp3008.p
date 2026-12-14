{ SPDX-License-Identifier: MIT }
program Peripheral;
label 900, 999;
var status: integer;
procedure BusOk; extern;
procedure BusError; extern;
function ClAdcSelect(a, b, c, d: integer): integer; extern;
function ClAdcReadSingle(a: integer): integer; extern;
function ClAdcReadDifferential(a: integer): integer; extern;
begin
  status := ClAdcSelect(13, 15, 16, 14);
  if status <> 0 then goto 900;
  status := ClAdcReadSingle(0);
  if status <> 512 then goto 900;
  status := ClAdcReadSingle(3);
  if status <> 767 then goto 900;
  status := ClAdcReadDifferential(0);
  if status <> 512 then goto 900;
  status := ClAdcReadSingle(8);
  if status <> -1 then goto 900;
  BusOk;
  goto 999;
900: BusError;
999:
end.
