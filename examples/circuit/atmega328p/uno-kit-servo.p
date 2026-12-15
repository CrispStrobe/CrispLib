(* SPDX-License-Identifier: MIT *)
program uno_kit_servo;
(* Signal on D9. Use the servo's rated external supply and common ground. *)
var status, ignored: integer;
function ClSg90Attach(pin, minimum, maximum: integer): integer; extern;
function ClSg90Angle(degrees: integer): integer; extern;
function ClSg90Pulse(microseconds: integer): integer; extern;
function ClSg90Read: integer; extern;
function ClSg90Wait(milliseconds: integer): integer; extern;
function ClSg90Detach: integer; extern;
function ClKitPrint(value: integer): integer; extern;
function ClKitPut(octet: integer): integer; extern;
begin
  status := ClSg90Attach(9, 1100, 1900);
  if status = 0 then status := ClSg90Wait(120);
  if status = 0 then status := ClSg90Angle(45);
  if status = 0 then status := ClSg90Wait(120);
  if status = 0 then status := ClSg90Pulse(1700);
  if status = 0 then status := ClSg90Wait(160);
  if status = 0 then ignored := ClKitPrint(ClSg90Read)
  else ignored := ClKitPrint(status);
  ignored := ClKitPut(10);
  ignored := ClSg90Detach;
  if status = 0 then status := ClSg90Wait(60);
  ignored := ClKitPrint(status);
  ignored := ClKitPut(10)
end.
