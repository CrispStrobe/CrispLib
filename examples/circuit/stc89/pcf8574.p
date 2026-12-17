{ SPDX-License-Identifier: MIT }
{ A 1 releases the pin for input. A 0 drives the pin low. Read back the levels at the pins. }
program Peripheral(output);
label 900, 910;
function ClPcf8574Write(a, b, c, d: integer): integer; extern;
function ClPcf8574Read(a, b, c: integer): integer; extern;
begin
  if ClPcf8574Write(6, 7, 32, 251) <> 0 then goto 900;
  if ClPcf8574Read(6, 7, 32) <> 250 then goto 900;
  if ClPcf8574Read(6, 7, 33) <> -3 then goto 900;
  writeln('BUS OK'); goto 910;
900: writeln('BUS ERROR');
910:
end.
