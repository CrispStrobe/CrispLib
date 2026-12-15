(* SPDX-License-Identifier: MIT *)
program uno_kit_inputs;
var status, key, state, button, oldbutton, ignored: integer;
function ClKeypadBegin(debouncems: integer): integer; extern;
function ClKeypadHold(holdms: integer): integer; extern;
function ClKeypadScan: integer; extern;
function ClKeypadState(keyindex: integer): integer; extern;
function ClKeypadChar(keyindex: integer): integer; extern;
function ClEncoderBegin(edges: integer): integer; extern;
function ClEncoderPoll: integer; extern;
function ClEncoderPosition: integer; extern;
function ClEncoderButton: integer; extern;
function ClKitPrint(value: integer): integer; extern;
function ClKitPut(octet: integer): integer; extern;
procedure Report(kind, value: integer);
begin
  ignored := ClKitPut(kind);
  ignored := ClKitPut(32);
  ignored := ClKitPrint(value);
  ignored := ClKitPut(10)
end;
begin
  status := ClKeypadBegin(20);
  if status = 0 then status := ClKeypadHold(80);
  if status = 0 then status := ClEncoderBegin(4);
  if status = 0 then begin
    oldbutton := ClEncoderButton;
    while true do begin
      if ClKeypadScan = 1 then
        for key := 0 to 15 do begin
          state := ClKeypadState(key);
          if state = 2 then Report(ord('K'), ClKeypadChar(key));
          if state = 4 then Report(ord('H'), ClKeypadChar(key))
        end;
      if ClEncoderPoll <> 0 then Report(ord('E'), ClEncoderPosition);
      button := ClEncoderButton;
      if button <> oldbutton then Report(ord('S'), button);
      oldbutton := button
    end
  end
end.
