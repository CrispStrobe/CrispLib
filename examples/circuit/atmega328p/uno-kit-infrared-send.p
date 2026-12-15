(* SPDX-License-Identifier: MIT *)
program uno_kit_infrared_send;
var status, ignored: integer;
function ClIrNecSend(lowbyte, highbyte, command, extended: integer): integer; extern;
function ClIrNecSendRepeat: integer; extern;
function ClKitWait(milliseconds: integer): integer; extern;
function ClKitPrint(value: integer): integer; extern;
function ClKitPut(octet: integer): integer; extern;
begin
  status := ClIrNecSend(0, 0, 69, 0);
  if status = 0 then begin
    ignored := ClKitWait(43);
    status := ClIrNecSendRepeat
  end;
  if status = 0 then begin
    ignored := ClKitWait(100);
    status := ClIrNecSend(52, 18, 165, 1)
  end;
  ignored := ClKitPrint(status);
  ignored := ClKitPut(10)
end.
