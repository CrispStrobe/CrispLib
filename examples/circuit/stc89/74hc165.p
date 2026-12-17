{ SPDX-License-Identifier: MIT }
{ The controller reads QH after using the active-low load pin to capture all eight inputs. }
{ Read eight strapped parallel inputs. }
program Peripheral(output);
label 900, 999;
var status: integer;
function ClShift165Read(a, b, c: integer): integer; extern;
begin
  status := ClShift165Read(7, 2, 5);
  if status <> 165 then goto 900;
  writeln('BUS OK');
  goto 999;
900: writeln('BUS ERROR');
999:
end.
