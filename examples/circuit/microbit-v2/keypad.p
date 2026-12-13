program keypad;
var status: integer;
{ micro:bit V2 rows P0/P1/P2/P8, columns P12/P13/P14/P16 }
function ClKeypad4SetRows(r0,r1,r2,r3: integer): integer; extern;
function ClKeypad4ScanColumns(c0,c1,c2,c3: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
procedure keyreport(status: integer); extern;

procedure scanconfigured;
var key: integer;
begin
  key := ClKeypad4ScanColumns(12, 13, 14, 16);
  if key = -2 then status := 2
  else if key = 10 then
    if ClKeypad4ScanColumns(12, 13, 14, 8) = -1 then
      if ClKeypad4ScanColumns(12, 13, 14, 7) = -1 then
        if ClDelayMs(100) = 0 then begin
          key := ClKeypad4ScanColumns(12, 13, 14, 16);
          if key = 0 then status := 3
          else if key = 10 then status := 4
        end
end;

begin
  status := 1;
  if ClKeypad4ScanColumns(12, 13, 14, 16) = -1 then
    if ClKeypad4SetRows(0, 1, 2, 8) = 0 then
      if ClKeypad4SetRows(0, 1, 2, 2) = -1 then scanconfigured;
  keyreport(status)
end.
