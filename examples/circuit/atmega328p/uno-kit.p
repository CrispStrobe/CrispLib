(* SPDX-License-Identifier: MIT *)
program uno_kit;
var status: integer;
function ClSevenSegmentBegin(commonanode, digitactivehigh: integer): integer; extern;
function ClSevenSegmentNumber(value, decimals, leadingzeroes: integer): integer; extern;
function ClSevenSegmentBrightness(percent: integer): integer; extern;
function ClSevenSegmentRefresh: integer; extern;
begin
  status := ClSevenSegmentBegin(0, 1);
  if status = 0 then status := ClSevenSegmentNumber(123, 2, 0);
  if status = 0 then status := ClSevenSegmentBrightness(70);
  while status = 0 do status := ClSevenSegmentRefresh
end.
