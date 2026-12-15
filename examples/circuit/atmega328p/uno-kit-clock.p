(* SPDX-License-Identifier: MIT *)
program uno_kit_clock;
var status, ignored: integer;
function ClDs1307Read: integer; extern;
function ClDs1307Field(field: integer): integer; extern;
function ClDs1307Running: integer; extern;
function ClKitWait(milliseconds: integer): integer; extern;
function ClKitPrint(value: integer): integer; extern;
function ClKitPut(octet: integer): integer; extern;
begin
  status := ClDs1307Running;
  if status = 1 then
    repeat
      status := ClDs1307Read;
      if status = 0 then begin
        ignored := ClKitPrint(ClDs1307Field(2));
        ignored := ClKitPut(58);
        ignored := ClKitPrint(ClDs1307Field(1));
        ignored := ClKitPut(58);
        ignored := ClKitPrint(ClDs1307Field(0));
        ignored := ClKitPut(10)
      end;
      ignored := ClKitWait(1000)
    until status <> 0;
  ignored := ClKitPrint(status);
  ignored := ClKitPut(10)
end.
