(* SPDX-License-Identifier: MIT *)
program uno_kit_pir;
var status, event, ready, ignored: integer;
function ClPirBegin(pin, warmupseconds: integer): integer; extern;
function ClPirPoll: integer; extern;
function ClPirReady: integer; extern;
function ClPirLevel: integer; extern;
function ClKitPut(octet: integer): integer; extern;
function ClKitPrint(value: integer): integer; extern;
function ClKitWait(milliseconds: integer): integer; extern;
begin
  status := ClPirBegin(7, 60);
  ready := 0;
  while status = 0 do begin
    event := ClPirPoll;
    if event < 0 then status := event
    else begin
      if (ready = 0) and (ClPirReady = 1) then begin
        ignored := ClKitPut(82);
        ignored := ClKitPut(32);
        ignored := ClKitPrint(ClPirLevel);
        ignored := ClKitPut(10)
      end;
      ready := ClPirReady;
      if event > 0 then begin
        ignored := ClKitPut(69);
        ignored := ClKitPut(32);
        ignored := ClKitPrint(event);
        ignored := ClKitPut(10)
      end;
      ignored := ClKitWait(10)
    end
  end;
  ignored := ClKitPrint(status);
  ignored := ClKitPut(10)
end.
