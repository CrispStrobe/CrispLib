(* SPDX-License-Identifier: MIT *)
program uno_kit_cooperative_signals;
var status, activity: integer;
function ClBuzzerBegin(pin, activehigh: integer): integer; extern;
function ClBuzzerStart(milliseconds: integer): integer; extern;
function ClBuzzerToneStart(frequency, milliseconds: integer): integer; extern;
function ClBuzzerSilence: integer; extern;
function ClRelayBegin(pin, activehigh: integer): integer; extern;
function ClRelayPulse(milliseconds: integer): integer; extern;
function ClRelayPulseStart(milliseconds: integer): integer; extern;
function ClRelayCancel: integer; extern;
function ClSignalsPoll: integer; extern;
function ClKitWait(milliseconds: integer): integer; extern;
function ClKitPut(octet: integer): integer; extern;
function ClKitPrint(value: integer): integer; extern;
begin
  status := ClBuzzerBegin(6, 1);
  if status = 0 then status := ClRelayBegin(8, 0);
  if status = 0 then status := ClKitWait(5);
  if status = 0 then status := ClBuzzerStart(40);
  if status = 0 then status := ClRelayPulseStart(70);
  if status = 0 then begin
    activity := ClSignalsPoll;
    while (activity = 3) and (status = 0) do begin
      status := ClKitWait(1);
      activity := ClSignalsPoll
    end;
    if activity <> 2 then status := -1
  end;
  if status = 0 then status := ClBuzzerBegin(5, 1);
  if status = 0 then status := ClBuzzerToneStart(500, 80);
  if status = 0 then begin
    activity := ClSignalsPoll;
    while activity = 3 do begin
      (* Check another input or peripheral between calls. *)
      activity := ClSignalsPoll
    end;
    if activity <> 1 then status := -1
  end;
  if status = 0 then status := ClRelayPulseStart(200);
  (* Deliberately miss several tone edges before polling and cancelling. *)
  if status = 0 then status := ClKitWait(7);
  if status = 0 then begin
    if ClSignalsPoll <> 3 then status := -1
  end;
  if status = 0 then status := ClRelayCancel;
  if status = 0 then status := ClBuzzerSilence;
  if status = 0 then status := ClSignalsPoll;
  (* The blocking relay call continues to service the scheduled buzzer. *)
  if status = 0 then status := ClBuzzerBegin(6, 1);
  if status = 0 then status := ClBuzzerStart(10);
  if status = 0 then status := ClRelayPulse(25);
  if status = 0 then status := ClSignalsPoll;
  if status <> 0 then begin
    activity := ClBuzzerSilence;
    activity := ClRelayCancel
  end;
  activity := ClKitPut(67);
  activity := ClKitPut(32);
  activity := ClKitPrint(status);
  activity := ClKitPut(10)
end.
