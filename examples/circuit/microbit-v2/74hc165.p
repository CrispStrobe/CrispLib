{ SPDX-License-Identifier: MIT }
{ The controller reads QH after using the active-low load pin to capture all eight inputs. }
{ Read eight strapped parallel inputs. }
program Peripheral(output);
label 900, 999;
var status: integer;
procedure ClReport(status: integer); extern;
function ClShift165Read(a, b, c: integer): integer; extern;
begin
  status := ClShift165Read(2, 13, 8);
  if status <> 165 then goto 900;
  ClReport(0);
  goto 999;
900: ClReport(1);
999:
end.
