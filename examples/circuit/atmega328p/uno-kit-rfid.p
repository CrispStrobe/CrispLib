(* SPDX-License-Identifier: MIT *)
program uno_kit_rfid;
var status, octet, ignored: integer;
function ClMfrc522Begin: integer; extern;
function ClMfrc522Poll: integer; extern;
function ClMfrc522UidLength: integer; extern;
function ClMfrc522UidByte(index: integer): integer; extern;
function ClMfrc522Sak: integer; extern;
function ClKitWait(milliseconds: integer): integer; extern;
function ClKitPrint(value: integer): integer; extern;
function ClKitPut(octet: integer): integer; extern;
begin
  status := ClMfrc522Begin;
  if status = 0 then
    repeat
      status := ClMfrc522Poll;
      if status = 1 then begin
        for octet := 0 to ClMfrc522UidLength - 1 do begin
          ignored := ClKitPrint(ClMfrc522UidByte(octet));
          ignored := ClKitPut(32)
        end;
        ignored := ClKitPrint(ClMfrc522Sak);
        ignored := ClKitPut(10)
      end else if status < 0 then begin
        ignored := ClKitPrint(status);
        ignored := ClKitPut(10)
      end;
      ignored := ClKitWait(150)
    until false
  else begin
    ignored := ClKitPrint(status);
    ignored := ClKitPut(10)
  end
end.
