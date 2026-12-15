{ SPDX-License-Identifier: MIT }
program Peripheral(output);
label 900;
var status: integer;
function ClServoPulse(a, b, c: integer): integer; extern;
begin
  status := ClServoPulse(8, 1, 12);
  if status <> 0 then goto 900;
  status := ClServoPulse(8, 2, 12);
  if status <> 0 then goto 900;
  status := ClServoPulse(8, 0, 12);
  if status <> -1 then goto 900;
  status := ClServoPulse(8, 2, 0);
  if status <> -1 then goto 900;
  writeln('SERVO OK'); halt;
900: writeln('SERVO ERROR');
end.
