(* SPDX-License-Identifier: MIT *)
program uno_kit_lcd_entry;
(* LCD RS D12, E D11, DB4..DB7 D5..D2, RW grounded. *)
var status: integer;
function ClParallelLcdBegin: integer; extern;
function ClParallelLcdCursor(column, row: integer): integer; extern;
function ClParallelLcdPut(octet: integer): integer; extern;
function ClParallelLcdAutoscroll(enabled: integer): integer; extern;
function ClParallelLcdLeftToRight: integer; extern;
function ClParallelLcdRightToLeft: integer; extern;
function ClParallelLcdHome: integer; extern;
begin
  status := ClParallelLcdBegin;
  if status = 0 then status := ClParallelLcdPut(ord('A'));
  if status = 0 then status := ClParallelLcdPut(ord('B'));
  (* From row two, column two, write 321 right to left to get 123. *)
  if status = 0 then status := ClParallelLcdRightToLeft;
  if status = 0 then status := ClParallelLcdCursor(2, 1);
  if status = 0 then status := ClParallelLcdPut(ord('3'));
  if status = 0 then status := ClParallelLcdPut(ord('2'));
  if status = 0 then status := ClParallelLcdPut(ord('1'));
  if status = 0 then status := ClParallelLcdAutoscroll(1);
  if status = 0 then status := ClParallelLcdCursor(4, 1);
  if status = 0 then status := ClParallelLcdPut(ord('!'));
  (* Updating direction keeps autoscroll on. *)
  if status = 0 then status := ClParallelLcdLeftToRight;
  if status = 0 then status := ClParallelLcdCursor(2, 0);
  if status = 0 then status := ClParallelLcdPut(ord('C'));
  if status = 0 then status := ClParallelLcdPut(ord('D'));
  if status = 0 then status := ClParallelLcdAutoscroll(0);
  if status = 0 then status := ClParallelLcdPut(ord('E'));
  (* Home reveals ABCDE and 123 ! on the two rows. *)
  if status = 0 then status := ClParallelLcdHome
end.
