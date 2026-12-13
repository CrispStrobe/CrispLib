{ SPDX-License-Identifier: MIT }
program Peripherals(output);
label 900;
var reading: integer;
procedure ClReport(status: integer); extern;
function ClKeypad4Scan(a, b: integer): integer; extern;
function ClDelayMs(a: integer): integer; extern;
begin
  if ClKeypad4Scan(0, 4) <> 10 then goto 900;
  if ClKeypad4Scan(0, 2) <> -1 then goto 900;
  if ClDelayMs(100) <> 0 then goto 900;
  reading := ClKeypad4Scan(0, 4);
  if reading = 0 then ClReport(2);
  if reading = 10 then ClReport(0);
900: ClReport(1)
end.
