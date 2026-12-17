{ SPDX-License-Identifier: MIT }
{ The controller reads QH after using the active-low load pin to capture all eight inputs. }
{ Read eight strapped parallel inputs. }
program Peripheral(output);
label 900, 999;
var status: integer;
procedure BusOk; extern;
procedure BusError; extern;
function ClShift165Read(a, b, c: integer): integer; extern;
begin
  status := ClShift165Read(18, 7, 10);
  if status <> 165 then goto 900;
  BusOk;
  goto 999;
900: BusError;
999:
end.
