{ SPDX-License-Identifier: MIT }
program Peripheral(output);
label 900, 910;
function ClDacWrite(a, b, c, d: integer): integer; extern;
function ClDacRead(a, b, c: integer): integer; extern;
begin
  if ClDacWrite(6, 7, 97, 2048) <> 0 then goto 900;
  if ClDacRead(6, 7, 97) <> 2048 then goto 900;
  if ClDacRead(6, 7, 96) <> -3 then goto 900;
  writeln('BUS OK'); goto 910;
900: writeln('BUS ERROR');
910:
end.
