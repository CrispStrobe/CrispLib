(* SPDX-License-Identifier: MIT *)
program uno_kit_eeprom_block;
(* Reserve the last four EEPROM bytes. Serial output is decimal at 9600. *)
var size, base, index, status, ignored: integer;
function ClUnoEepromLength: integer; extern;
function ClUnoEepromBlockPut(index, value: integer): integer; extern;
function ClUnoEepromBlockGet(index: integer): integer; extern;
function ClUnoEepromBlockRead(address, count: integer): integer; extern;
function ClUnoEepromBlockUpdate(address, count: integer): integer; extern;
function ClUnoEepromBlockProgress: integer; extern;
function ClKitPrint(value: integer): integer; extern;
function ClKitPut(octet: integer): integer; extern;
procedure ReportResult(value: integer);
begin
  ignored := ClKitPrint(value);
  ignored := ClKitPut(10)
end;
begin
  size := ClUnoEepromLength;
  base := size - 4;
  ReportResult(ClUnoEepromBlockRead(size, 0));
  ReportResult(ClUnoEepromBlockUpdate(base, 4));
  ignored := ClUnoEepromBlockPut(0, 41);
  ignored := ClUnoEepromBlockPut(1, 255);
  ignored := ClUnoEepromBlockPut(2, 7);
  ignored := ClUnoEepromBlockPut(3, 126);
  ReportResult(ClUnoEepromBlockUpdate(size - 1, 2));
  status := ClUnoEepromBlockUpdate(base, 4);
  ReportResult(status);
  ReportResult(ClUnoEepromBlockProgress);
  if status >= 0 then begin
    status := ClUnoEepromBlockRead(base, 4);
    ReportResult(status);
    ReportResult(ClUnoEepromBlockProgress);
    for index := 0 to 3 do ReportResult(ClUnoEepromBlockGet(index));
    if status >= 0 then ReportResult(ClUnoEepromBlockUpdate(base, 4))
  end
end.
