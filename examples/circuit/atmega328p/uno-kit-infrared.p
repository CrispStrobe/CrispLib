(* SPDX-License-Identifier: MIT *)
program uno_kit_infrared;
var status, ignored: integer;
function ClIrNecBegin(pin: integer): integer; extern;
function ClIrNecPoll: integer; extern;
function ClIrNecAddressByte(highbyte: integer): integer; extern;
function ClIrNecCommand: integer; extern;
function ClKitPrint(value: integer): integer; extern;
function ClKitPut(octet: integer): integer; extern;
begin
  status := ClIrNecBegin(11);
  if status = 0 then begin
    while true do begin
      status := ClIrNecPoll;
      if status > 0 then begin
        ignored := ClKitPrint(ClIrNecAddressByte(0));
        ignored := ClKitPut(47);
        ignored := ClKitPrint(ClIrNecAddressByte(1));
        ignored := ClKitPut(32);
        ignored := ClKitPrint(ClIrNecCommand);
        ignored := ClKitPut(32);
        ignored := ClKitPrint(status);
        ignored := ClKitPut(10)
      end
    end
  end else begin
    ignored := ClKitPrint(status);
    ignored := ClKitPut(10)
  end
end.
