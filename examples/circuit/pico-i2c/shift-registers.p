{ SPDX-License-Identifier: MIT }
program Peripherals(output);
label 900, 910;
function ClShift595Write(a, b, c, d: integer): integer; extern;
function ClDelayMs(a: integer): integer; extern;
function ClShift165Read(a, b, c: integer): integer; extern;
function ClSegment595Digit(a, b, c, d: integer): integer; extern;
function ClSegment595Clear(a, b, c: integer): integer; extern;
function crisp_rp2040_circuit_init: integer; extern;
begin
  if crisp_rp2040_circuit_init <> 0 then goto 900;
  if ClShift595Write(6, 7, 8, 165) <> 0 then goto 900;
  if ClDelayMs(100) <> 0 then goto 900;
  if ClShift165Read(18, 7, 10) <> 165 then goto 900;
  if ClSegment595Digit(6, 7, 8, 10) <> 0 then goto 900;
  if ClDelayMs(100) <> 0 then goto 900;
  if ClSegment595Clear(6, 7, 8) <> 0 then goto 900;
  writeln('BUS OK'); goto 910;
900: writeln('BUS ERROR');
910:
end.
