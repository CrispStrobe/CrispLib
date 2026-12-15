(* SPDX-License-Identifier: MIT *)
program uno_kit_stepper;
var status: integer;
function ClStepperBegin(rate: integer): integer; extern;
function ClStepperMoveTo(position: integer): integer; extern;
function ClStepperMoving: integer; extern;
function ClStepperRun: integer; extern;
function ClStepperRelease: integer; extern;
function ClKitWait(milliseconds: integer): integer; extern;
begin
  status := ClStepperBegin(250);
  if status = 0 then status := ClStepperMoveTo(8);
  while (status >= 0) and (ClStepperMoving <> 0) do status := ClStepperRun;
  if status >= 0 then status := ClKitWait(4);
  if status >= 0 then status := ClStepperMoveTo(0);
  while (status >= 0) and (ClStepperMoving <> 0) do status := ClStepperRun;
  if status >= 0 then status := ClKitWait(4);
  if status >= 0 then status := ClStepperRelease
end.
