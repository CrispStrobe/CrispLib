{ SPDX-License-Identifier: MIT }
{ The controller reads QH after using the active-low load pin to capture all eight inputs. }
{ Read eight strapped parallel inputs. }
program Peripheral(output);
label 900, 999;
var status: integer;
function ClShift165Read(a, b, c: integer): integer; extern;
function crisp_w65c22_circuit_init: integer; extern;
begin
  if crisp_w65c22_circuit_init <> 0 then goto 900;
  status := ClShift165Read(15, 8, 14);
  if status <> 165 then goto 900;
  writeln('BUS OK');
  goto 999;
900: writeln('BUS ERROR');
999:
end.
