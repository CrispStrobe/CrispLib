(* SPDX-License-Identifier: MIT *)
program motor_test;
label 900;
var motor, status: integer;
function ClMotorBegin(enable, input1, input2: integer): integer; extern;
function ClMotorForward(motor: integer): integer; extern;
function ClMotorReverse(motor: integer): integer; extern;
function ClMotorCoast(motor: integer): integer; extern;
function ClMotorBrake(motor: integer): integer; extern;
function ClDelayMs(milliseconds: integer): integer; extern;
begin
  motor := ClMotorBegin(8, 12, 16);
  if motor >= 0 then
  begin
    if ClDelayMs(30) <> 0 then goto 900;
    if ClMotorForward(motor) <> 0 then goto 900;
    if ClDelayMs(120) <> 0 then goto 900;
    if ClMotorCoast(motor) <> 0 then goto 900;
    if ClDelayMs(50) <> 0 then goto 900;
    if ClMotorReverse(motor) <> 0 then goto 900;
    if ClDelayMs(130) <> 0 then goto 900;
    if ClMotorBrake(motor) <> 0 then goto 900;
    if ClDelayMs(70) <> 0 then goto 900;
900: status := ClMotorCoast(motor);
    if status <> 0 then halt
  end
end.
