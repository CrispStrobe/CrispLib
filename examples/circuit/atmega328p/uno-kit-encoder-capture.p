(* SPDX-License-Identifier: MIT *)
program uno_kit_encoder_capture;
(* Encoder A/CLK D10, B/DT D11, switch D12, shared ground. *)
var status, movement, button, previous, ignored: integer;
function ClEncoderBegin(edges: integer): integer; extern;
function ClEncoderCapture(enabled: integer): integer; extern;
function ClEncoderPoll: integer; extern;
function ClEncoderPosition: integer; extern;
function ClEncoderButton: integer; extern;
function ClKitWait(milliseconds: integer): integer; extern;
function ClKitPut(octet: integer): integer; extern;
function ClKitPrint(value: integer): integer; extern;

procedure report(kind, value: integer);
begin
  ignored := ClKitPut(kind);
  ignored := ClKitPut(32);
  ignored := ClKitPrint(value);
  ignored := ClKitPut(10)
end;

begin
  status := ClEncoderBegin(4);
  if status = 0 then status := ClEncoderCapture(1);
  report(ord('R'), status);
  if status = 0 then begin
    previous := ClEncoderButton;
    while true do begin
      (* Capture runs while the foreground loop waits. *)
      ignored := ClKitWait(10);
      movement := ClEncoderPoll;
      if movement <> 0 then report(ord('E'), ClEncoderPosition);
      button := ClEncoderButton;
      if button <> previous then begin
        report(ord('S'), button);
        previous := button
      end
    end
  end
end.
