(* SPDX-License-Identifier: MIT *)
program colorsensor;
const bus = 1;
var counts: integer;
function crisp_tcs34725_circuit_begin(bus: integer): integer; extern;
function crisp_tcs34725_circuit_read_clear(bus: integer): integer; extern;
procedure clreport(status: integer); extern;

begin
  if crisp_tcs34725_circuit_begin(bus) <> 0 then clreport(1);
  counts := crisp_tcs34725_circuit_read_clear(bus);
  if counts <> 50000 then clreport(1);
  clreport(0)
end.
