(* SPDX-License-Identifier: MIT *)
program uno_kit_lcd;
type DisplayLine = packed array [1..16] of char;
var line: DisplayLine; status: integer;
function ClParallelLcdBegin: integer; extern;
function ClParallelLcdCursor(column, row: integer): integer; extern;
function ClParallelLcdText(var message: DisplayLine; length: integer): integer; extern;
begin
  status := ClParallelLcdBegin;
  if status = 0 then begin
    line := 'CrispLib on Uno ';
    status := ClParallelLcdText(line, 15)
  end;
  if status = 0 then status := ClParallelLcdCursor(0, 1);
  if status = 0 then begin
    line := 'Pascal / BASIC  ';
    status := ClParallelLcdText(line, 14)
  end
end.
