{ SPDX-License-Identifier: MIT }
program Peripherals(output);
label 900, 910;
var reading: integer;
function ClKeypad4Scan(a, b: integer): integer; extern;
function ClDelayMs(a: integer): integer; extern;
begin
  if ClKeypad4Scan(16, 12) <> 10 then goto 900;
  if ClKeypad4Scan(16, 16) <> -1 then goto 900;
  if ClDelayMs(100) <> 0 then goto 900;
  reading := ClKeypad4Scan(16, 12);
  if reading = 0 then writeln('LIVE OK')
  else if reading <> 10 then goto 900;
  writeln('BUS OK'); goto 910;
900: writeln('BUS ERROR');
910:
end.
