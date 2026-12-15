(* SPDX-License-Identifier: MIT *)
program uno_kit_imu;
var status, ignored: integer;
function ClQmi8658cBegin(address: integer): integer; extern;
function ClQmi8658cSample: integer; extern;
function ClQmi8658cByte(field, highbyte: integer): integer; extern;
function ClKitWait(milliseconds: integer): integer; extern;
function ClKitPrint(value: integer): integer; extern;
function ClKitPut(octet: integer): integer; extern;
begin
  status := ClQmi8658cBegin(0);
  while status >= 0 do begin
    status := ClQmi8658cSample;
    if status = 1 then begin
      ignored := ClKitPrint(ClQmi8658cByte(0, 0));
      ignored := ClKitPut(32);
      ignored := ClKitPrint(ClQmi8658cByte(0, 1));
      ignored := ClKitPut(10)
    end;
    ignored := ClKitWait(50)
  end;
  ignored := ClKitPrint(status);
  ignored := ClKitPut(10)
end.
