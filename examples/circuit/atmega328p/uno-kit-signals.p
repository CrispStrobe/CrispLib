(* SPDX-License-Identifier: MIT *)
program uno_kit_signals;
var status, ignored: integer;
function ClBuzzerBegin(pin, activehigh: integer): integer; extern;
function ClBuzzerSet(enabled: integer): integer; extern;
function ClBuzzerSilence: integer; extern;
function ClBuzzerTone(frequency, milliseconds: integer): integer; extern;
function ClRelayBegin(pin, activehigh: integer): integer; extern;
function ClRelayPulse(milliseconds: integer): integer; extern;
function ClRelaySet(enabled: integer): integer; extern;
function ClKitWait(milliseconds: integer): integer; extern;
function ClKitPrint(value: integer): integer; extern;
function ClKitPut(octet: integer): integer; extern;
begin
  status := ClBuzzerBegin(6, 1);
  if status = 0 then status := ClRelayBegin(8, 1);
  if status = 0 then begin
    ignored := ClKitWait(20);
    ignored := ClBuzzerSet(1);
    ignored := ClKitWait(40);
    ignored := ClBuzzerSilence;
    status := ClBuzzerBegin(5, 1)
  end;
  if status = 0 then status := ClBuzzerTone(1000, 60);
  if status = 0 then status := ClRelayPulse(50);
  if status = 0 then begin
    ignored := ClKitWait(20);
    ignored := ClRelaySet(1);
    ignored := ClKitWait(30);
    ignored := ClRelaySet(0)
  end;
  ignored := ClKitPut(83);
  ignored := ClKitPut(32);
  ignored := ClKitPrint(status);
  ignored := ClKitPut(10)
end.
