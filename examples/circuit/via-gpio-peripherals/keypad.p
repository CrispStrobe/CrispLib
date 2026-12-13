{ SPDX-License-Identifier: MIT }
program Peripherals(output);
label 900, 910;
var reading: integer;
function ClKeypad4Scan(a, b: integer): integer; extern;
function ClDelayMs(a: integer): integer; extern;
function crisp_w65c22_circuit_init: integer; extern;
begin
  if crisp_w65c22_circuit_init <> 0 then goto 900;
  if ClKeypad4Scan(12, 8) <> 10 then goto 900;
  if ClKeypad4Scan(12, 10) <> -1 then goto 900;
  if ClDelayMs(100) <> 0 then goto 900;
  reading := ClKeypad4Scan(12, 8);
  if reading = 0 then writeln('LIVE OK')
  else if reading <> 10 then goto 900;
  writeln('BUS OK'); goto 910;
900: writeln('BUS ERROR');
910:
end.
