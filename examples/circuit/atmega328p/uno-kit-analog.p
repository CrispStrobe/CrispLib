(* SPDX-License-Identifier: MIT *)
program uno_kit_analog;
var status, rawx, rawy, rawt, ignored: integer;
function ClAnalogBegin: integer; extern;
function ClAnalogRead(channel: integer): integer; extern;
function ClAnalogAxis(raw, lo, center, hi, deadzone: integer): integer; extern;
function ClAnalogTemperature(raw, highside: integer): integer; extern;
function ClAnalogSwitchBegin(pin, pullup: integer): integer; extern;
function ClAnalogSwitchLevel: integer; extern;
function ClKitPrint(value: integer): integer; extern;
function ClKitPut(octet: integer): integer; extern;
function ClKitWait(milliseconds: integer): integer; extern;
procedure Value(number, separator: integer);
begin
  ignored := ClKitPrint(number);
  ignored := ClKitPut(separator)
end;
begin
  status := ClAnalogBegin;
  if status = 0 then status := ClAnalogSwitchBegin(2, 1);
  while status = 0 do begin
    rawx := ClAnalogRead(0);
    rawy := ClAnalogRead(1);
    rawt := ClAnalogRead(2);
    if (rawx < 0) or (rawy < 0) or (rawt < 0) then status := -1
    else begin
      Value(rawx, 32);
      Value(rawy, 32);
      Value(rawt, 10);
      Value(ClAnalogAxis(rawx, 0, 512, 1023, 20), 32);
      Value(ClAnalogAxis(rawy, 0, 512, 1023, 20), 32);
      Value(ClAnalogTemperature(rawt, 1), 32);
      Value(ClAnalogSwitchLevel, 10);
      ignored := ClKitWait(250)
    end
  end;
  Value(status, 10)
end.
