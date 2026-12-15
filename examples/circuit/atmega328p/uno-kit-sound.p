(* SPDX-License-Identifier: MIT *)
program uno_kit_sound;
var status, event, ignored: integer;
function ClSoundBegin(channel, pin, activehigh: integer): integer; extern;
function ClSoundWindow(samples, trigger, release: integer): integer; extern;
function ClSoundPoll: integer; extern;
function ClSoundPeak: integer; extern;
function ClSoundActive: integer; extern;
function ClSoundComparator: integer; extern;
function ClKitPut(octet: integer): integer; extern;
function ClKitPrint(value: integer): integer; extern;
begin
  status := ClSoundBegin(0, 3, 1);
  if status = 0 then status := ClSoundWindow(16, 64, 16);
  while status = 0 do begin
    event := ClSoundPoll;
    if event < 0 then status := event;
    if event > 0 then begin
      ignored := ClKitPrint(event);
      ignored := ClKitPut(32);
      ignored := ClKitPrint(ClSoundPeak);
      ignored := ClKitPut(32);
      ignored := ClKitPrint(ClSoundActive);
      ignored := ClKitPut(32);
      ignored := ClKitPrint(ClSoundComparator);
      ignored := ClKitPut(10)
    end
  end;
  ignored := ClKitPrint(status);
  ignored := ClKitPut(10)
end.
