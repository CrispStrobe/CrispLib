(* SPDX-License-Identifier: MIT *)
program uno_kit_eeprom;
(* Reserve the last EEPROM byte. Serial output is previous, update status,
   repeated update status and final byte, one value per line at 9600 baud. *)
var address, value, ignored: integer;
function ClUnoEepromLength: integer; extern;
function ClUnoEepromRead(address: integer): integer; extern;
function ClUnoEepromUpdate(address, octet: integer): integer; extern;
function ClKitPrint(value: integer): integer; extern;
function ClKitPut(octet: integer): integer; extern;
begin
  address := ClUnoEepromLength - 1;
  value := ClUnoEepromRead(address);
  ignored := ClKitPrint(value);
  ignored := ClKitPut(10);
  value := ClUnoEepromUpdate(address, 7);
  ignored := ClKitPrint(value);
  ignored := ClKitPut(10);
  value := ClUnoEepromUpdate(address, 7);
  ignored := ClKitPrint(value);
  ignored := ClKitPut(10);
  value := ClUnoEepromRead(address);
  ignored := ClKitPrint(value);
  ignored := ClKitPut(10)
end.
