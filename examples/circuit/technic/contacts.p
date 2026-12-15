(* SPDX-License-Identifier: MIT *)
program techniccontacts(output);
var result: integer;
function crisp_rp2040_circuit_init: integer; extern;
function clcircuit(service, a, b, c, d: integer): integer; extern;

procedure check(status: integer);
begin
  if status <> 0 then halt
end;

begin
  check(crisp_rp2040_circuit_init);
  check(clcircuit(1, 4, 1, 0, 0));
  check(clcircuit(1, 5, 1, 0, 0));
  check(clcircuit(2, 5, 0, 0, 0));
  check(clcircuit(2, 4, 1, 0, 0));
  result := clcircuit(4, 300, 0, 0, 0);
  check(clcircuit(2, 4, 0, 0, 0));
  check(result)
end.
