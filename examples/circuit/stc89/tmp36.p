{ SPDX-License-Identifier: MIT }
program Peripherals(output);
label 900, 910;
var reading: integer;
function ClAdcSelect(a, b, c, d: integer): integer; extern;
function ClTmp36Millivolts(a, b: integer): integer; extern;
function ClDelayMs(a: integer): integer; extern;
begin
  if ClAdcSelect(2, 3, 6, 4) <> 0 then goto 900;
  if ClTmp36Millivolts(0, 5000) <> 747 then goto 900;
  if ClDelayMs(100) <> 0 then goto 900;
  reading := ClTmp36Millivolts(0, 5000);
  if reading = 400 then writeln('LIVE OK')
  else if reading <> 747 then goto 900;
  writeln('BUS OK'); goto 910;
900: writeln('BUS ERROR');
910:
end.
