{ SPDX-License-Identifier: MIT }
program Peripherals(output);
label 900, 910;
function ClShift595Write(a, b, c, d: integer): integer; extern;
function ClDelayMs(a: integer): integer; extern;
function ClShift165Read(a, b, c: integer): integer; extern;
function ClSegment595Digit(a, b, c, d: integer): integer; extern;
function ClSegment595Clear(a, b, c: integer): integer; extern;
function crisp_w65c22_circuit_init: integer; extern;
begin
  if crisp_w65c22_circuit_init <> 0 then goto 900;
  if ClShift595Write(9, 8, 13, 165) <> 0 then goto 900;
  if ClDelayMs(100) <> 0 then goto 900;
  if ClShift165Read(15, 8, 14) <> 165 then goto 900;
  if ClSegment595Digit(9, 8, 13, 10) <> 0 then goto 900;
  if ClDelayMs(100) <> 0 then goto 900;
  if ClSegment595Clear(9, 8, 13) <> 0 then goto 900;
  writeln('BUS OK'); goto 910;
900: writeln('BUS ERROR');
910:
end.
