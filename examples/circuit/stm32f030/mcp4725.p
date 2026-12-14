{ SPDX-License-Identifier: MIT }
program Peripheral;
label 900;
procedure clreport(status: integer); extern;
function ClDacWrite(a, b, c, d: integer): integer; extern;
function ClDacRead(a, b, c: integer): integer; extern;
begin
  if ClDacWrite(0, 1, 97, 2048) <> 0 then goto 900;
  if ClDacRead(0, 1, 97) <> 2048 then goto 900;
  if ClDacRead(0, 1, 96) <> -3 then goto 900;
  clreport(0);
900: clreport(1)
end.
