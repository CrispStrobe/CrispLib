(* SPDX-License-Identifier: MIT *)
program uno_kit_rgb;
var status: integer;
function ClRgbBegin(anode: integer): integer; extern;
function ClRgbWrite(red, green, blue: integer): integer; extern;
function ClRgbBrightness(level: integer): integer; extern;
function ClRgbClear: integer; extern;
function ClKitWait(milliseconds: integer): integer; extern;
begin
  status := ClRgbBegin(0);
  if status = 0 then begin
    status := ClRgbWrite(64, 128, 255);
    status := ClKitWait(100);
    status := ClRgbBrightness(128);
    status := ClKitWait(100);
    status := ClRgbClear
  end
end.
